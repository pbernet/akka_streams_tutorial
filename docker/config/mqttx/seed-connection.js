// Seeds MQTTX Web (service mqttx-web in docker-compose.yml) with a connection to the local
// Mosquitto broker via Websockets, including a subscription to "myTopic" (used by alpakka.mqtt.MqttEcho)
//
// MQTTX Web keeps its data in the browser localStorage under the key "db" and adds missing defaults on startup.
// The connection is only added when it is missing, so changes made in the UI are kept.
// To reset: delete the connection in the UI and reload the page.
(function () {
    var id = 'local-mosquitto'
    var db = JSON.parse(localStorage.getItem('db') || '{}')
    db.connections = db.connections || []
    if (db.connections.some(function (c) {
        return c.id === id
    })) return

    // Local time in the format used by MQTTX, eg 2026-12-03 19:57:51:393
    var d = new Date()
    var pad = function (n, len) {
        return String(n).padStart(len || 2, '0')
    }
    var now = d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + ' ' +
        pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()) + ':' + pad(d.getMilliseconds(), 3)
    db.connections.push({
        id: id,
        name: 'Local Mosquitto',
        clientId: 'mqttx_' + Math.random().toString(16).slice(2, 10),
        clientIdWithTime: false,
        protocol: 'ws',
        host: window.location.hostname,
        port: 9001,
        path: '/mqtt',
        username: '',
        password: '',
        ssl: false,
        certType: '',
        rejectUnauthorized: true,
        ALPNProtocols: '',
        ca: '',
        cert: '',
        key: '',
        clean: true,
        keepalive: 60,
        connectTimeout: 10,
        reconnect: true,
        reconnectPeriod: 4000,
        mqttVersion: '3.1.1',
        createAt: now,
        updateAt: now,
        // The UI needs a color to render the subscription
        subscriptions: [{id: 'my-topic', topic: 'myTopic', qos: 0, disabled: false, color: '#34C388', createAt: now}],
        messages: [],
        pushProps: {},
        unreadMessageCount: 0,
        client: {connected: false},
        will: {lastWillTopic: '', lastWillPayload: '', lastWillQos: 0, lastWillRetain: false, properties: {}},
        properties: {}
    })
    localStorage.setItem('db', JSON.stringify(db))
})()
