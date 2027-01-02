// Pure, DOM-free helpers for applying default and column sorts to view context data.

function getPath(obj, key) {
    var value = obj;
    var parts = key.split('.');
    for (var i = 0; i < parts.length; i++) {
        if (value === null || value === undefined) {
            return undefined;
        }
        value = value[parts[i]];
    }
    return value;
}

// keys separated by '+' are summed numerically (e.g. "memory_depth+backend_depth").
function extractValue(obj, key, type) {
    if (type === 'number' && key.indexOf('+') !== -1) {
        var terms = key.split('+');
        var sum = 0;
        for (var i = 0; i < terms.length; i++) {
            sum += toNumber(getPath(obj, terms[i]));
        }
        return sum;
    }
    return getPath(obj, key);
}

function toNumber(v) {
    var n = Number(v);
    return isNaN(n) ? 0 : n;
}

function compareValues(a, b, type) {
    if (type === 'number') {
        var na = toNumber(a);
        var nb = toNumber(b);
        if (na < nb) {
            return -1;
        }
        return na > nb ? 1 : 0;
    }
    var sa = a === undefined || a === null ? '' : String(a);
    var sb = b === undefined || b === null ? '' : String(b);
    if (sa < sb) {
        return -1;
    }
    return sa > sb ? 1 : 0;
}

function sortItems(items, rules) {
    if (!Array.isArray(items)) {
        return items;
    }
    var indexed = items.map(function(item, i) {
        return {'item': item, 'pos': i};
    });
    indexed.sort(function(a, b) {
        for (var i = 0; i < rules.length; i++) {
            var rule = rules[i];
            var cmp = compareValues(extractValue(a.item, rule.key, rule.type),
                extractValue(b.item, rule.key, rule.type), rule.type);
            if (cmp !== 0) {
                return rule.desc ? -cmp : cmp;
            }
        }
        return a.pos - b.pos;
    });
    return indexed.map(function(entry) {
        return entry.item;
    });
}

function copyObject(obj) {
    var copy = {};
    for (var k in obj) {
        if (Object.prototype.hasOwnProperty.call(obj, k)) {
            copy[k] = obj[k];
        }
    }
    return copy;
}

// path lists property names from the scope root down to the target array. An array
// encountered while path segments remain means the remaining path applies to each item.
function sortAtPath(value, path, rules) {
    if (path.length === 0) {
        return sortItems(value, rules);
    }
    if (Array.isArray(value)) {
        return value.map(function(item) {
            return sortAtPath(item, path, rules);
        });
    }
    if (value === null || typeof value !== 'object') {
        return value;
    }
    var copy = copyObject(value);
    copy[path[0]] = sortAtPath(value[path[0]], path.slice(1), rules);
    return copy;
}

function buildRules(scopeConfig, activeSort) {
    var rules = [];
    if (activeSort) {
        rules.push({'key': activeSort.key, 'type': activeSort.type || 'string',
            'desc': activeSort.desc === true});
    }
    (scopeConfig.defaultSort || []).forEach(function(rule) {
        if (!activeSort || rule.key !== activeSort.key) {
            rules.push({'key': rule.key, 'type': rule.type || 'string',
                'desc': activeSort ? false : rule.desc === true});
        }
    });
    return rules.length ? rules : null;
}

// returns a shallow-copied context with configured scope arrays sorted without
// mutating the original context or model attributes.
function applySort(ctx, currentSort, sortScopes) {
    if (!ctx || !sortScopes) {
        return ctx;
    }
    var result = copyObject(ctx);
    Object.keys(sortScopes).forEach(function(scope) {
        var cfg = sortScopes[scope];
        var active = currentSort && currentSort.scope === scope ? currentSort : null;
        var rules = buildRules(cfg, active);
        if (!rules) {
            return;
        }
        result[cfg.path[0]] = sortAtPath(result[cfg.path[0]], cfg.path.slice(1), rules);
    });
    return result;
}

module.exports = {
    'getPath': getPath,
    'compareValues': compareValues,
    'sortItems': sortItems,
    'applySort': applySort
};
