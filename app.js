const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const mysql = require('mysql2/promise');
const config = require('./config');

// Construire l'URL du WebSocket source
const sourceWsUrl = `ws://${config.SOURCE_WS_IP}:${config.SOURCE_WS_PORT}${config.SOURCE_WS_PATH}`;

// Pool MySQL
const pool = mysql.createPool({
  host: config.DB_HOST,
  port: config.DB_PORT,
  user: config.DB_USER,
  password: config.DB_PASSWORD,
  database: config.DB_NAME,
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0
});

// Express HTTP API
const app = express();
app.use(express.json());

// GET /data -> retourne toutes les mesures (trier par ts asc)
app.get('/data', async (req, res) => {
  try {
    const [rows] = await pool.query('SELECT ts, product_id, quality FROM ' +  config.TABLE_NAME + ' ORDER BY ts ASC');
    res.json(rows);
  } catch (err) {
    console.error('Erreur DB /data:', err);
    res.status(500).json({ error: 'Erreur serveur' });
  }
});

// Démarrer serveur HTTP
const httpServer = app.listen(config.HTTP_PORT, () => {
  console.log(`HTTP API démarrée sur http://localhost:${config.HTTP_PORT}`);
});

// WebSocket server interne pour diffuser les nouvelles valeurs aux clients
const wssServer = new WebSocketServer({ port: config.WS_SERVER_PORT });
wssServer.on('connection', (ws) => {
  console.log('Client WS connecté (broadcast)');
  ws.on('close', () => console.log('Client WS de broadcast déconnecté'));
});
console.log(`WebSocket server interne démarré sur ws://localhost:${config.WS_SERVER_PORT}`);

// Fonction utilitaire : broadcast JSON à tous les clients connectés
function broadcastToClients(obj) {
  const message = JSON.stringify(obj);
  for (const client of wssServer.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}

// Insère la mesure en BD (préparé)
async function insertMeasurement(ts, productId, quality) {
  const sql = 'INSERT INTO ' +  config.TABLE_NAME + ' (time, product_id, quality) VALUES (?, ?, ?)';
  // ts doit être compatible DATETIME ; si c'est une ISO string, MySQL accepte souvent, 
  // sinon on peut formater en YYYY-MM-DD HH:MM:SS
  await pool.execute(sql, [ts, productId, quality]);
}

// Connexion au WebSocket de la machine avec reconnexion automatique
let sourceWs = null;
let reconnectDelay = 1000; // ms initial

function connectToSourceWs() {
  console.log(`Connexion au WebSocket source: ${sourceWsUrl}`);
  sourceWs = new WebSocket(sourceWsUrl);

  sourceWs.on('open', () => {
    console.log('Connecté au WebSocket source');
    reconnectDelay = 1000; // reset delay
  });

  sourceWs.on('message', async (data) => {
    try {

      console.log("Nouvelle donnée reçue");
      // On s'attend à recevoir un JSON
      const obj = JSON.parse(data);
      console.log(obj);
      

      // Extraction / normalisation des champs :
      // - timestamp (ts) : on accepte 'timestamp' ou 'ts' ou Date ISO dans 'timestamp'
      // - product_id : number
      // - quality : peut être "97.84%" ou 97.84 ; on convertit en nombre décimal (sans %)
      let ts = obj.timestamp ?? obj.ts ?? null;
      if (!ts) {
        // si pas de timestamp, on utilise maintenant()
        ts = new Date().toISOString();
      }

      ts = ts.slice(0, 19).replace('T', ' ');

      const productId = parseInt(obj.product_id ?? obj.productId ?? obj.id ?? NaN, 10);
      if (Number.isNaN(productId)) {
        console.warn('Message reçu sans product_id valide, ignoré:', obj);
        return;
      }

      // quality parsing
      let qualityRaw = obj.quality ?? obj.q ?? null;
      if (qualityRaw === null) {
        console.warn('Message reçu sans quality, ignoré:', obj);
        return;
      }

      // stripper % si présent et forcer float
      if (typeof qualityRaw === 'string') {
        qualityRaw = qualityRaw.replace('%', '').trim();
      }
      const quality = parseFloat(qualityRaw);
      if (Number.isNaN(quality)) {
        console.warn('Quality non numérique, ignoré:', obj);
        return;
      }

      // Insérer en base (format ts accepté: ISO string)
      try {
        await insertMeasurement(ts, productId, quality);
        const saved = { ts, product_id: productId, quality };
        console.log('Mesure insérée:', saved);

        // Diffuser la nouvelle valeur à tous les clients WebSocket internes
        broadcastToClients(saved);
      } catch (dbErr) {
        console.error('Erreur insertion DB:', dbErr);
      }

    } catch (err) {
      console.error('Erreur parsing message WS source:', err, 'raw:', data.toString());
    }
  });

  sourceWs.on('close', (code, reason) => {
    console.warn(`WS source déconnecté (code=${code}) raison=${reason}. Reconnexion dans ${reconnectDelay}ms`);
    setTimeout(() => {
      reconnectDelay = Math.min(reconnectDelay * 1.5, 60000); // backoff jusqu'à 60s
      connectToSourceWs();
    }, reconnectDelay);
  });

  sourceWs.on('error', (err) => {
    console.error('Erreur WebSocket source:', err);
    // close() déclenchera 'close' et la reconnexion
    try { sourceWs.close(); } catch (e) {}
  });
}

// Lancer la connexion au WebSocket source
connectToSourceWs();

// Nettoyage à l'arrêt
process.on('SIGINT', async () => {
  console.log('Arrêt demandé, fermeture...');
  try {
    if (sourceWs && sourceWs.readyState === WebSocket.OPEN) sourceWs.close();
  } catch (e) {}
  try {
    wssServer.close();
    httpServer.close();
    await pool.end();
  } catch (e) {}
  process.exit(0);
});