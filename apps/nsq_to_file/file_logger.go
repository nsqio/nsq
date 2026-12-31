package main

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/nsqio/nsq/internal/lg"
)

// how often to sync after termination, while waiting for in-flight messages
const drainSyncInterval = 100 * time.Millisecond

type FileLogger struct {
	logger   *slog.Logger
	opts     *Options
	topic    string
	consumer *nsq.Consumer

	out            *os.File
	writer         io.Writer
	gzipWriter     *gzip.Writer
	logChan        chan *nsq.Message
	filenameFormat string

	termChan chan bool
	hupChan  chan bool

	// for rotation
	filename string
	openTime time.Time
	filesize int64
	rev      uint
}

func NewFileLogger(logger *slog.Logger, opts *Options, topic string, cfg *nsq.Config) (*FileLogger, error) {
	computedFilenameFormat, err := computeFilenameFormat(opts, topic)
	if err != nil {
		return nil, err
	}

	consumer, err := nsq.NewConsumer(topic, opts.Channel, cfg)
	if err != nil {
		return nil, err
	}

	f := &FileLogger{
		logger:         logger.With("topic", topic, "channel", opts.Channel),
		opts:           opts,
		topic:          topic,
		consumer:       consumer,
		logChan:        make(chan *nsq.Message, 1),
		filenameFormat: computedFilenameFormat,
		termChan:       make(chan bool),
		hupChan:        make(chan bool),
	}
	consumer.AddHandler(f)

	err = consumer.ConnectToNSQDs(opts.NSQDTCPAddrs)
	if err != nil {
		return nil, err
	}

	err = consumer.ConnectToNSQLookupds(opts.NSQLookupdHTTPAddrs)
	if err != nil {
		return nil, err
	}

	return f, nil
}

func (f *FileLogger) HandleMessage(m *nsq.Message) error {
	m.DisableAutoResponse()
	f.logChan <- m
	return nil
}

func (f *FileLogger) router() {
	pos := 0
	output := make([]*nsq.Message, f.opts.MaxInFlight)
	sync := false
	ticker := time.NewTicker(f.opts.SyncInterval)
	closeFile := false
	exit := false
	termChan := f.termChan
	var drainChan <-chan time.Time

	for {
		select {
		case <-f.consumer.StopChan:
			sync = true
			closeFile = true
			exit = true
		case <-termChan:
			termChan = nil // closed, so it would always be ready
			ticker.Stop()
			f.consumer.Stop()
			// StopChan is closed once all in-flight messages are finished,
			// so keep syncing until then
			drainTicker := time.NewTicker(drainSyncInterval)
			defer drainTicker.Stop()
			drainChan = drainTicker.C
			sync = true
		case <-drainChan:
			sync = true
		case <-f.hupChan:
			sync = true
			closeFile = true
		case <-ticker.C:
			if f.needsRotation() {
				if f.opts.SkipEmptyFiles {
					closeFile = true
				} else {
					f.updateFile()
				}
			}
			sync = true
		case m := <-f.logChan:
			if f.needsRotation() {
				f.updateFile()
				sync = true
			}
			_, err := f.Write(m.Body)
			if err != nil {
				lg.Fatal(f.logger, "failed to write message to disk", "error", err)
			}
			_, err = f.Write([]byte("\n"))
			if err != nil {
				lg.Fatal(f.logger, "failed to write newline to disk", "error", err)
			}
			output[pos] = m
			pos++
			if pos == cap(output) {
				sync = true
			}
		}

		if sync || f.consumer.IsStarved() {
			if pos > 0 {
				f.logger.Info("syncing records to disk", "records", pos)
				err := f.Sync()
				if err != nil {
					lg.Fatal(f.logger, "failed to sync messages", "error", err)
				}
				for pos > 0 {
					pos--
					m := output[pos]
					m.Finish()
					output[pos] = nil
				}
			}
			sync = false
		}

		if closeFile {
			f.Close()
			closeFile = false
		}

		if exit {
			break
		}
	}
}

func (f *FileLogger) Close() {
	if f.out == nil {
		return
	}

	if f.gzipWriter != nil {
		err := f.gzipWriter.Close()
		if err != nil {
			lg.Fatal(f.logger, "failed to close GZIP writer", "error", err)
		}
	}
	err := f.out.Sync()
	if err != nil {
		lg.Fatal(f.logger, "failed to fsync output file", "error", err)
	}
	err = f.out.Close()
	if err != nil {
		lg.Fatal(f.logger, "failed to close output file", "error", err)
	}

	// Move file from work dir to output dir if necessary, taking care not
	// to overwrite existing files
	if f.opts.WorkDir != f.opts.OutputDir {
		src := f.out.Name()
		dst := filepath.Join(f.opts.OutputDir, strings.TrimPrefix(src, f.opts.WorkDir))

		// Optimistic rename
		f.logger.Info("moving finished file", "from", src, "to", dst)
		err := exclusiveRename(src, dst)
		if err == nil {
			f.out = nil
			return
		} else if !os.IsExist(err) {
			lg.Fatal(f.logger, "unable to move file", "from", src, "to", dst, "error", err)
		}

		// Optimistic rename failed, so we need to generate a new
		// destination file name by bumping the revision number.
		_, filenameTmpl := filepath.Split(f.filename)
		dstDir, _ := filepath.Split(dst)
		dstTmpl := filepath.Join(dstDir, filenameTmpl)

		for i := f.rev + 1; ; i++ {
			f.logger.Warn("destination file already exists", "path", dst)
			dst := strings.ReplaceAll(dstTmpl, "<REV>", fmt.Sprintf("-%06d", i))
			err := exclusiveRename(src, dst)
			if err != nil {
				if os.IsExist(err) {
					continue // next rev
				}
				lg.Fatal(f.logger, "unable to rename file", "from", src, "to", dst, "error", err)
			}
			f.logger.Info("renamed finished file to avoid overwrite", "from", src, "to", dst)
			break
		}
	}

	f.out = nil
}

func (f *FileLogger) Write(p []byte) (int, error) {
	n, err := f.writer.Write(p)
	f.filesize += int64(n)
	return n, err
}

func (f *FileLogger) Sync() error {
	var err error
	if f.gzipWriter != nil {
		// finish current gzip stream and start a new one (concatenated)
		// gzip stream trailer has checksum, and can indicate which messages were ACKed
		err = f.gzipWriter.Close()
		if err != nil {
			return err
		}
		err = f.out.Sync()
		f.gzipWriter, _ = gzip.NewWriterLevel(f.out, f.opts.GZIPLevel)
		f.writer = f.gzipWriter
	} else {
		err = f.out.Sync()
	}
	return err
}

func (f *FileLogger) currentFilename() string {
	t := time.Now()
	datetime := strftime(f.opts.DatetimeFormat, t)
	return strings.ReplaceAll(f.filenameFormat, "<DATETIME>", datetime)
}

func (f *FileLogger) needsRotation() bool {
	if f.out == nil {
		return true
	}

	filename := f.currentFilename()
	if filename != f.filename {
		f.logger.Info("new filename, rotating", "path", filename)
		return true // rotate by filename
	}

	if f.opts.RotateInterval > 0 {
		if s := time.Since(f.openTime); s > f.opts.RotateInterval {
			f.logger.Info("rotate interval elapsed, rotating", "since_open", s)
			return true // rotate by interval
		}
	}

	if f.opts.RotateSize > 0 && f.filesize > f.opts.RotateSize {
		f.logger.Info("file exceeds rotate size, rotating", "path", f.out.Name(), "size", f.filesize, "rotate_size", f.opts.RotateSize)
		return true // rotate by size
	}

	return false
}

func (f *FileLogger) updateFile() {
	f.Close() // uses current f.filename and f.rev to resolve rename dst conflict

	filename := f.currentFilename()
	if filename != f.filename {
		f.rev = 0 // reset revision to 0 if it is a new filename
	} else {
		f.rev++
	}
	f.filename = filename
	f.openTime = time.Now()

	fullPath := path.Join(f.opts.WorkDir, filename)
	err := makeDirFromPath(fullPath)
	if err != nil {
		lg.Fatal(f.logger, "unable to create dir", "error", err)
	}

	var fi os.FileInfo
	for ; ; f.rev++ {
		absFilename := strings.ReplaceAll(fullPath, "<REV>", fmt.Sprintf("-%06d", f.rev))

		// If we're using a working directory for in-progress files,
		// proactively check for duplicate file names in the output dir to
		// prevent conflicts on rename in the normal case
		if f.opts.WorkDir != f.opts.OutputDir {
			outputFileName := filepath.Join(f.opts.OutputDir, strings.TrimPrefix(absFilename, f.opts.WorkDir))
			err := makeDirFromPath(outputFileName)
			if err != nil {
				lg.Fatal(f.logger, "unable to create dir", "error", err)
			}

			_, err = os.Stat(outputFileName)
			if err == nil {
				f.logger.Warn("output file already exists", "path", outputFileName)
				continue // next rev
			} else if !os.IsNotExist(err) {
				lg.Fatal(f.logger, "unable to stat output file", "path", outputFileName, "error", err)
			}
		}

		openFlag := os.O_WRONLY | os.O_CREATE
		if f.opts.GZIP || f.opts.RotateInterval > 0 {
			openFlag |= os.O_EXCL
		} else {
			openFlag |= os.O_APPEND
		}
		f.out, err = os.OpenFile(absFilename, openFlag, 0666)
		if err != nil {
			if os.IsExist(err) {
				f.logger.Warn("working file already exists", "path", absFilename)
				continue // next rev
			}
			lg.Fatal(f.logger, "unable to open file", "path", absFilename, "error", err)
		}

		f.logger.Info("opening file", "path", absFilename)

		fi, err = f.out.Stat()
		if err != nil {
			lg.Fatal(f.logger, "unable to stat file", "path", f.out.Name(), "error", err)
		}
		f.filesize = fi.Size()

		if f.opts.RotateSize > 0 && f.filesize > f.opts.RotateSize {
			f.logger.Info("file exceeds rotate size, rotating", "path", f.out.Name(), "size", f.filesize, "rotate_size", f.opts.RotateSize)
			continue // next rev
		}

		break // good file
	}

	if f.opts.GZIP {
		f.gzipWriter, _ = gzip.NewWriterLevel(f.out, f.opts.GZIPLevel)
		f.writer = f.gzipWriter
	} else {
		f.writer = f.out
	}
}

func makeDirFromPath(path string) error {
	dir, _ := filepath.Split(path)
	if dir != "" {
		return os.MkdirAll(dir, 0770)
	}
	return nil
}

func exclusiveRename(src, dst string) error {
	err := os.Link(src, dst)
	if err != nil {
		return err
	}

	err = os.Remove(src)
	if err != nil {
		return err
	}

	return nil
}

func computeFilenameFormat(opts *Options, topic string) (string, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return "", err
	}
	shortHostname := strings.Split(hostname, ".")[0]

	identifier := shortHostname
	if len(opts.HostIdentifier) != 0 {
		identifier = strings.ReplaceAll(opts.HostIdentifier, "<SHORT_HOST>", shortHostname)
		identifier = strings.ReplaceAll(identifier, "<HOSTNAME>", hostname)
	}

	cff := opts.FilenameFormat
	if opts.GZIP || opts.RotateSize > 0 || opts.RotateInterval > 0 || opts.WorkDir != opts.OutputDir {
		if !strings.Contains(cff, "<REV>") {
			return "", errors.New("missing <REV> in --filename-format when gzip, rotation, or work dir enabled")
		}
	} else {
		// remove <REV> as we don't need it
		cff = strings.ReplaceAll(cff, "<REV>", "")
	}
	cff = strings.ReplaceAll(cff, "<TOPIC>", topic)
	cff = strings.ReplaceAll(cff, "<HOST>", identifier)
	cff = strings.ReplaceAll(cff, "<PID>", fmt.Sprintf("%d", os.Getpid()))
	if opts.GZIP && !strings.HasSuffix(cff, ".gz") {
		cff = cff + ".gz"
	}

	return cff, nil
}
