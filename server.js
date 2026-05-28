// server.js — Punto de entrada
// Express sirve el health check que Railway/Render necesitan.
// El engine de copy trading corre en paralelo.

require('dotenv').config();

const express      = require('express');
const { runEngine } = require('./engine');

const app  = express();
const PORT = process.env.PORT || 3000;

// ── Health check ── Railway y Render lo usan para saber si el proceso vive
app.get('/', (req, res) => {
    res.json({
        status:  'running',
        service: 'Copy Trading Engine',
        uptime:  `${Math.floor(process.uptime())}s`,
        time:    new Date().toISOString(),
    });
});

app.get('/health', (req, res) => res.json({ ok: true }));

// ── Arrancar servidor ─────────────────────────────────────────────────────
app.listen(PORT, () => {
    console.log(`\n🚀 Servidor HTTP escuchando en :${PORT}`);
    console.log(`   Health check: http://localhost:${PORT}/health\n`);

    // Arrancar el motor de copy trading
    runEngine().catch(err => {
        console.error('❌ Error fatal en el engine:', err);
        process.exit(1);
    });
});
