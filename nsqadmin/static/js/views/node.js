var Pubsub = require('../lib/pubsub');
var AppState = require('../app_state');

var BaseView = require('./base');

var NodeView = BaseView.extend({
    className: 'node container-fluid',

    template: require('./spinner.hbs'),

    events: {
        'click th[data-sort]': 'onSortHeader'
    },

    sortConfig: {
        'topics': {
            'path': ['topics'],
            'defaultSort': [{'key': 'topic_name', 'type': 'string'}]
        },
        'channels': {
            'path': ['topics', 'channels'],
            'defaultSort': [{'key': 'channel_name', 'type': 'string'}]
        },
        'clients': {
            'path': ['topics', 'channels', 'clients'],
            'defaultSort': [
                {'key': 'hostname', 'type': 'string'},
                {'key': 'client_id', 'type': 'string'},
                {'key': 'remote_address', 'type': 'string'}
            ]
        }
    },

    initialize: function() {
        BaseView.prototype.initialize.apply(this, arguments);
        this.listenTo(AppState, 'change:graph_interval', this.render);
        this.model.fetch()
            .done(function(data) {
                this.template = require('./node.hbs');
                this.render({'message': data['message']});
            }.bind(this))
            .fail(this.handleViewError.bind(this))
            .always(Pubsub.trigger.bind(Pubsub, 'view:ready'));
    }
});

module.exports = NodeView;
