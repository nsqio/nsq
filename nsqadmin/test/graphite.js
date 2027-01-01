// Run from nsqadmin after npm ci: node test/graphite.js
const assert = require('assert').strict;
const Handlebars = require('hbsfy/runtime');
const querystring = require('querystring');

// Exercise the registered helpers without a browser or unrelated view partials.
const settings = {
    GRAPHITE_URL: 'http://graphite',
    STATSD_INTERVAL: 60,
    STATSD_PREFIX: 'nsq.%s',
    STATSD_COUNTER_FORMAT: 'stats.counters.%s.count',
    STATSD_GAUGE_FORMAT: 'stats.gauges.%s'
};
require.cache[require.resolve('../static/js/app_state')] = {
    exports: {get: key => settings[key]}
};
for (const partial of ['error', 'warning']) {
    require.cache[require.resolve('../static/js/views/' + partial + '.hbs')] = {exports: ''};
}
require('jquery').param = query => querystring.stringify(query);
require('../static/js/lib/handlebars_helpers');

const helpers = Handlebars.helpers;
function target(url) {
    return new URL(url).searchParams.get('target');
}

const host = 'nsq.example:4151';
const latency = {topic: 'orders', channel: 'work', percentiles: [{quantile: 0.99}]};
assert.equal(target(helpers.large_graph('node', host, '', '', 'gc_runs')),
    'summarize(scale(movingAverage(stats.counters.nsq.nsq_example_4151.mem.gc_runs.count,45),' +
    '0.016666666666666666),"60sec","avg")');
assert.equal(target(helpers.sparkline('e2e', '*', latency, '', 'e2e_processing_latency')),
    'summarize(scale(averageSeries(stats.gauges.nsq.*.topic.orders.channel.work.' +
    'e2e_processing_latency_99),0.000001),"60sec","avg")');

settings.STATSD_PREFIX = 'cluster.%s.';
settings.STATSD_COUNTER_FORMAT = 'counts.%s.total';
assert.equal(helpers.rate('topic', host, 'orders', ''),
    'sumSeries(counts.cluster.nsq_example_4151.topic.orders.message_count.total)');

settings.STATSD_PREFIX = '';
settings.STATSD_COUNTER_FORMAT = '';
settings.STATSD_GAUGE_FORMAT = '';
assert.equal(helpers.rate('channel', host, 'orders', 'work'),
    'sumSeries(topic.orders.channel.work.message_count)');
assert.equal(target(helpers.sparkline('node', host, '', '', 'heap_objects')),
    'summarize(mem.heap_objects,"60sec","avg")');
