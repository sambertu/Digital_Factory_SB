const express = require('express');
const mqtt = require('mqtt');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const CONFIG_FILE = path.join(__dirname, 'rules.json');
let stateCache = {};
let rules = [];

function loadRulesFromJson(jsonString) {
    const data = JSON.parse(jsonString);
    if (!data.rules || !Array.isArray(data.rules)) {
        throw new Error("Il JSON deve contenere un array 'rules'.");
    }
    rules = data.rules;
}

try {
    if (fs.existsSync(CONFIG_FILE)) {
        loadRulesFromJson(fs.readFileSync(CONFIG_FILE, 'utf-8'));
        console.log(`Caricate ${rules.length} regole iniziali.`);
    }
} catch (err) {
    console.error("Errore nel caricamento iniziale di rules.json:", err.message);
}

// --- LOGICA MQTT ---
const mqttClient = mqtt.connect('mqtt://localhost:1883');

mqttClient.on('connect', () => {
    console.log('Connesso al broker MQTT');
    mqttClient.subscribe('factory/+/+/state');
    mqttClient.subscribe('factory/orchestrator/config');
});

mqttClient.on('message', (topic, message) => {
    const payloadRaw = message.toString();

    if (topic === 'factory/orchestrator/config') {
        try {
            loadRulesFromJson(payloadRaw);
            const formatted = JSON.stringify(JSON.parse(payloadRaw), null, 2);
            fs.writeFileSync(CONFIG_FILE, formatted, 'utf-8');
            console.log('Configurazione JSON aggiornata via MQTT.');
        } catch (err) {
            console.error('Errore nel JSON ricevuto via MQTT:', err.message);
        }
        return;
    }

    let payload;
    try {
        payload = JSON.parse(payloadRaw);
    } catch (e) {
        return;
    }

    const assetKey = topic.substring(0, topic.lastIndexOf('/'));
    stateCache[assetKey] = payload;
    evaluateRules(topic, payload);
});

function evaluateCondition(expression, context) {
    try {
        const fn = new Function(...Object.keys(context), `return (${expression});`);
        return Boolean(fn(...Object.values(context)));
    } catch (err) {
        console.error(`Errore nella valutazione di "${expression}":`, err.message);
        return false;
    }
}

function evaluateRules(triggerTopic, triggerPayload) {
    const context = {
        state_cache: stateCache,
        payload: triggerPayload,
        trigger: { topic: triggerTopic, payload: triggerPayload }
    };

    for (const rule of rules) {
        if (rule.trigger && rule.trigger.topic === triggerTopic) {
            if (!evaluateCondition(rule.trigger.condition, context)) continue;

            const guards = rule.guards || [];
            if (guards.every(guard => evaluateCondition(guard, context))) {
                for (const action of rule.actions) {
                    const delay = action.delay || 0;
                    setTimeout(() => {
                        mqttClient.publish(
                            action.target_topic,
                            JSON.stringify(action.payload),
                            { qos: 1 }
                        );
                    }, delay);
                }
            }
        }
    }
}

// --- ENDPOINT WEB APP ---
app.get('/api/status', (req, res) => {
    res.json({ states: stateCache, rules_count: rules.length });
});

app.get('/api/config', (req, res) => {
    try {
        const content = fs.existsSync(CONFIG_FILE)
            ? fs.readFileSync(CONFIG_FILE, 'utf-8')
            : JSON.stringify({ rules: [] }, null, 2);
        res.json({ json_text: content });
    } catch (err) {
        res.status(500).json({ detail: err.message });
    }
});

app.post('/api/config', (req, res) => {
    try {
        const { json_text } = req.body;
        const parsed = JSON.parse(json_text);
        const formatted = JSON.stringify(parsed, null, 2);
        loadRulesFromJson(formatted);
        fs.writeFileSync(CONFIG_FILE, formatted, 'utf-8');
        res.json({ status: 'ok', rules_loaded: rules.length, formatted });
    } catch (err) {
        res.status(400).json({ detail: `JSON non valido: ${err.message}` });
    }
});

app.listen(3000, () => {
    console.log('Web App Orchestratore avviata su http://localhost:3000');
});