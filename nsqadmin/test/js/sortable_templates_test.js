'use strict';

var fs = require('node:fs');
var path = require('node:path');
var test = require('node:test');
var assert = require('node:assert/strict');
var Handlebars = require('handlebars');
var tableSort = require('../../static/js/lib/table_sort');

var viewsDir = path.join(__dirname, '..', '..', 'static', 'js', 'views');

// keep defaultSort configs in sync with views/*.js by reading their literal scope names
Handlebars.registerPartial('warning', '');
Handlebars.registerPartial('error', '');
Handlebars.registerHelper('basePath', function(p) { return p; });
Handlebars.registerHelper('sparkline', function() { return '/sparkline.png'; });
Handlebars.registerHelper('large_graph', function() { return '/graph.png'; });
Handlebars.registerHelper('rate', function() { return 'm'; });
Handlebars.registerHelper('commafy', function(n) { return String(n || 0); });
Handlebars.registerHelper('urlencode', function(s) { return encodeURIComponent(s); });
Handlebars.registerHelper('nanotohuman', function(n) { return String(n) + 'ns'; });
Handlebars.registerHelper('floatToPercent', function(f) { return Math.floor(f * 100); });
Handlebars.registerHelper('floatToDecimalPercent', function(f) { return (f * 100).toFixed(2); });
Handlebars.registerHelper('percSuffix', function() { return 'th'; });
Handlebars.registerHelper('eq', function(a, b) { return a === b; });
Handlebars.registerHelper('neq', function(a, b) { return a !== b; });
Handlebars.registerHelper('unlesseq', function(a, b, options) {
    return a !== b ? options.fn(this) : options.inverse(this);
});
Handlebars.registerHelper('and', function() {
    return arguments[0] && arguments[1];
});

function loadTemplate(name) {
    var source = fs.readFileSync(path.join(viewsDir, name + '.hbs'), 'utf8');
    return Handlebars.compile(source);
}

function stripTags(s) {
    return s.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
}

function rowsOf(html) {
    return (html.match(/<tr\b[^>]*>[\s\S]*?<\/tr>/g) || []).map(function(row) {
        return {'raw': row, 'text': stripTags(row),
            'isGraph': /class="[^"]*graph-row/.test(row),
            'isInfo': /class="[^"]*info/.test(row)};
    });
}

function sortScopesOf(viewRelPath) {
    var src = fs.readFileSync(path.join(viewsDir, viewRelPath), 'utf8');
    // evaluate only the sortConfig object from the view module in angle-sandbox form
    var match = src.match(/sortConfig:\s*(\{[\s\S]*?\n    \}),/);
    assert.ok(match, 'sortConfig found in ' + viewRelPath);
    // eslint-disable-next-line no-new-func
    var sortConfig = new Function('return (' + match[1] + ');')();

    // also confirm header sorting handler is wired in the view's events
    assert.ok(src.indexOf("'click th[data-sort]': 'onSortHeader'") !== -1,
        viewRelPath + ' binds click th[data-sort]');
    return sortConfig;
}

test('all sortable th scopes exist in matching view sortConfig', function() {
    var pairs = [
        ['nodes.hbs', 'nodes.js'],
        ['topics.hbs', 'topics.js'],
        ['topic.hbs', 'topic.js'],
        ['channel.hbs', 'channel.js'],
        ['node.hbs', 'node.js']
    ];
    pairs.forEach(function(pair) {
        var tpl = fs.readFileSync(path.join(viewsDir, pair[0]), 'utf8');
        var scopes = sortScopesOf(pair[1]);
        var matches = tpl.match(/<th\b[^>]*data-sort="[^"]+"[^>]*>/g) || [];
        assert.ok(matches.length > 0, pair[0] + ' has sortable headers');
        matches.forEach(function(th) {
            var scopeMatch = th.match(/data-sort-scope="([^"]+)"/);
            assert.ok(scopeMatch, th + ' has data-sort-scope');
            assert.ok(Object.prototype.hasOwnProperty.call(scopes, scopeMatch[1]),
                th + ' scope in ' + pair[1] + ' sortConfig');
        });
    });
});

test('topic.hbs keeps paired graph rows adjacent and Total row pinned below sorted nodes', function() {
    var tpl = loadTemplate('topic');
    var sortConfig = sortScopesOf('topic.js');
    var ctx = {
        'name': 'orders',
        'graph_active': true,
        'depth': 30,
        'message_count': 300,
        'channels': [
            {'channel_name': 'zeta', 'depth': 1, 'message_count': 10, 'in_flight_count': 0,
                'deferred_count': 0, 'requeue_count': 0, 'timeout_count': 0, 'client_count': 1},
            {'channel_name': 'alpha', 'depth': 5, 'message_count': 50, 'in_flight_count': 0,
                'deferred_count': 0, 'requeue_count': 0, 'timeout_count': 0, 'client_count': 2}
        ],
        'nodes': [
            {'hostname': 'host-b', 'hostname_port': 'host-b:4151', 'node': 'host-b:4150',
                'depth': 5, 'value_msg': 'first-low-depth', 'memory_depth': 1, 'backend_depth': 1,
                'message_count': 50, 'channels': [1, 2]},
            {'hostname': 'host-a', 'hostname_port': 'host-a:4151', 'node': 'host-a:4150',
                'depth': 100, 'value_msg': 'first-high-depth', 'memory_depth': 10, 'backend_depth': 20,
                'message_count': 250, 'channels': [1]}
        ]
    };

    var defaultHtml = tpl(tableSort.applySort(ctx, null, sortConfig));
    var defaultRows = rowsOf(defaultHtml);
    // each table has a <th> header row; nsqd table: header + 2*(data+graph) + Total + Total graph = 7 rows
    assert.equal(defaultRows.length, 12);
    assert.ok(defaultRows[1].text.indexOf('host-a:4151') !== -1);
    assert.equal(defaultRows[1].isGraph, false);
    assert.equal(defaultRows[2].isGraph, true);
    assert.ok(defaultRows[3].text.indexOf('host-b:4151') !== -1);
    assert.equal(defaultRows[4].isGraph, true);
    assert.equal(defaultRows[5].isInfo, true);
    assert.ok(defaultRows[5].text.indexOf('Total:') !== -1);
    assert.equal(defaultRows[6].isGraph, true);

    // active-sort click on Depth desc keeps pairs and Total intact when input reversed
    var descHtml = tpl(tableSort.applySort(Object.assign({}, ctx, {
        'nodes': [ctx.nodes[1], ctx.nodes[0]]
    }), {'scope': 'nodes', 'key': 'depth', 'type': 'number', 'desc': true}, sortConfig));
    var descRows = rowsOf(descHtml);
    // input [host-a(depth 100), host-b(depth 5)] sorted desc by depth -> host-a first, host-b next
    assert.ok(descRows[1].text.indexOf('host-a:4151') !== -1 && descRows[2].isGraph);
    assert.ok(descRows[3].text.indexOf('host-b:4151') !== -1 && descRows[4].isGraph);
    assert.ok(descRows[5].text.indexOf('Total:') !== -1);

    // ascending depth puts host-b (depth 5) first
    var ascHtml = tpl(tableSort.applySort(ctx, {
        'scope': 'nodes', 'key': 'depth', 'type': 'number', 'desc': false
    }, sortConfig));
    assert.ok(rowsOf(ascHtml)[1].text.indexOf('host-b:4151') !== -1);
});

test('node.hbs sorts topics, inner channels and per-channel clients without mixing hierarchy', function() {
    var tpl = loadTemplate('node');
    var sortConfig = sortScopesOf('node.js');
    var ctx = {
        'name': '127.0.0.1:4151',
        'total_messages': 100,
        'total_clients': 3,
        'graph_active': false,
        'topics': [
            {
                'topic_name': 'topic-z',
                'channels': [
                    {'channel_name': 'ch-b', 'clients': [
                        {'hostname': 'h-b', 'client_id': 'c9'},
                        {'hostname': 'h-a', 'client_id': 'c2'}
                    ]},
                    {'channel_name': 'ch-a', 'clients': []}
                ]
            },
            {
                'topic_name': 'topic-a',
                'channels': [
                    {'channel_name': 'ch-a', 'clients': []}
                ]
            }
        ]
    };

    // default sort -> topic-a before topic-z, ch-a before ch-b, clients ordered h-a(c1/c2)
    var defHtml = tpl(tableSort.applySort(ctx, null, sortConfig));
    var posTopicA = defHtml.indexOf('topic-a');
    var posTopicZ = defHtml.indexOf('topic-z');
    assert.ok(posTopicA >= 0 && posTopicA < posTopicZ);
    assert.ok(defHtml.indexOf('h-a') < defHtml.indexOf('h-b'));

    // sort topics by topic_name desc -> topic-z block moves as a whole with its own clients
    var sorted = tableSort.applySort(ctx, {
        'scope': 'topics', 'key': 'topic_name', 'type': 'string', 'desc': true
    }, sortConfig);
    assert.equal(sorted.topics[0].topic_name, 'topic-z');
    assert.equal(sorted.topics[0].channels.length, 2);
    var html = tpl(sorted);
    var idxZ = html.indexOf('topic-z');
    var idxA = html.indexOf('topic-a');
    assert.ok(idxZ > 0 && idxZ < idxA,
        'expected topic-z (' + idxZ + ') before topic-a (' + idxA + ')');
});
