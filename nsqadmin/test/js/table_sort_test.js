'use strict';

var test = require('node:test');
var assert = require('node:assert/strict');
var tableSort = require('../../static/js/lib/table_sort');

test('sorts numeric columns numerically in ascending and descending order', function() {
    var rows = [{depth: 100}, {depth: 3}, {depth: 20}];
    var asc = tableSort.sortItems(rows, [{key: 'depth', type: 'number', desc: false}]);
    assert.deepEqual(asc.map(function(r) { return r.depth; }), [3, 20, 100]);

    var desc = tableSort.sortItems(rows, [{key: 'depth', type: 'number', desc: true}]);
    assert.deepEqual(desc.map(function(r) { return r.depth; }), [100, 20, 3]);
});

test('handles missing or null fields and numeric strings without throwing', function() {
    var rows = [
        {'name': 'b', 'count': '10'},
        {'name': 'a'},
        {'name': 'c', 'count': null}
    ];
    var byCount = tableSort.sortItems(rows, [{key: 'count', type: 'number', desc: false}]);
    assert.deepEqual(byCount.map(function(r) { return r.name; }), ['a', 'c', 'b']);

    var byOther = tableSort.sortItems(rows, [{key: 'missing_region', type: 'string', desc: false}]);
    assert.deepEqual(byOther.map(function(r) { return r.name; }), ['b', 'a', 'c']);
});

test('sums + separated numeric keys for Memory + Disk sorting', function() {
    var rows = [
        {'name': 'small_total', 'memory_depth': 1, 'backend_depth': 10},
        {'name': 'large_mem', 'memory_depth': 8, 'backend_depth': 2}
    ];
    var sorted = tableSort.sortItems(rows, [
        {key: 'memory_depth+backend_depth', type: 'number'}
    ]);
    assert.deepEqual(sorted.map(function(r) { return r.name; }), ['large_mem', 'small_total']);
});

test('applies defaultSort, user column sort, asc tie-break rules and nested lengths', function() {
    var scopes = {
        'collection': {
            'path': ['collection'],
            'defaultSort': [
                {'key': 'hostname', 'type': 'string'},
                {'key': 'topics.length', 'type': 'number'}
            ]
        }
    };
    var ctx = {
        'collection': [
            {'hostname': 'z', 'topics': []},
            {'hostname': 'a', 'topics': [1], 'note': 'et'},
            {'hostname': 'a', 'topics': [1, 2]},
            {'hostname': 'a', 'topics': [1, 2]},
            {'hostname': 'a', 'topics': [], 'note': 'first-tie'}
        ]
    };

    var def = tableSort.applySort(ctx, null, scopes);
    assert.deepEqual(
        def.collection.map(function(r) { return r.hostname + ':' + r.topics.length; }),
        ['a:0', 'a:1', 'a:2', 'a:2', 'z:0']
    );
    assert.equal(def.collection[1].note, 'et');

    // click "topics.length" desc -> equal counts stay deterministic by defaultSort hostname
    var byCountDesc = tableSort.applySort(ctx, {
        'scope': 'collection', 'key': 'topics.length', 'type': 'number', 'desc': true
    }, scopes);
    assert.deepEqual(
        byCountDesc.collection.map(function(r) { return r.hostname + ':' + r.topics.length + ':' + (r.note || ''); }),
        ['a:2:', 'a:2:', 'a:1:et', 'a:0:first-tie', 'z:0:']
    );
});

test('does not mutate ctx or original arrays of nested objects', function() {
    var scopes = {
        'topics': {
            'path': ['topics'],
            'defaultSort': [{'key': 'topic_name', 'type': 'string'}]
        },
        'channels': {
            'path': ['topics', 'channels'],
            'defaultSort': [{'key': 'depth', 'type': 'number', 'desc': true}]
        },
        'clients': {
            'path': ['topics', 'channels', 'clients'],
            'defaultSort': [
                {'key': 'hostname', 'type': 'string'},
                {'key': 'client_id', 'type': 'string'}
            ]
        }
    };

    var ctx = {
        'topics': [
            {'topic_name': 'zeta', 'channels': [{'channel_name': 'c', 'depth': 1}]},
            {
                'topic_name': 'alpha',
                'channels': [
                    {'channel_name': 'c2', 'depth': 5, 'clients': [
                        {'hostname': 'h', 'client_id': '2'},
                        {'hostname': 'h', 'client_id': '1'}
                    ]},
                    {'channel_name': 'c1', 'depth': 9, 'clients': []}
                ]
            }
        ]
    };
    var before = JSON.stringify(ctx);
    var out = tableSort.applySort(ctx, null, scopes);
    assert.equal(JSON.stringify(ctx), before);
    assert.deepEqual(out.topics.map(function(t) { return t.topic_name; }), ['alpha', 'zeta']);
    assert.deepEqual(out.topics[0].channels.map(function(c) { return c.channel_name; }), ['c1', 'c2']);
    assert.deepEqual(
        out.topics[0].channels[1].clients.map(function(c) { return c.client_id; }),
        ['1', '2']
    );

    // user sort on clients scope propagates to every channel's client list
    var byClient = tableSort.applySort(ctx, {
        'scope': 'clients', 'key': 'client_id', 'type': 'string', 'desc': true
    }, scopes);
    assert.deepEqual(byClient.topics[0].channels[1].clients.map(function(c) { return c.client_id; }), ['2', '1']);
});

test('leaves array untouched when scope has no defaultSort and no active sort', function() {
    var scopes = {
        'clients': {'path': ['clients'], 'defaultSort': null}
    };
    var ctx = {'clients': [{'node': 'n2'}, {'node': 'n1'}], 'extra': 42};
    var out = tableSort.applySort(ctx, null, scopes);
    assert.deepEqual(out.clients.map(function(c) { return c.node; }), ['n2', 'n1']);
    assert.equal(out.extra, 42);
});

test('compareValues never returns NaN for mismatched numeric types', function() {
    assert.equal(tableSort.compareValues(10, '2', 'number'), 1);
    assert.equal(tableSort.compareValues('2', 10, 'number'), -1);
    assert.equal(tableSort.compareValues(undefined, '', 'string'), 0);
});
