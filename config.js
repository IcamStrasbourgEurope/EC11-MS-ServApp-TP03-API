module.exports = {
    // WebSocket source (le capteur / machine qui publie)
    SOURCE_WS_IP: '',    // remplacer par l'IP du serveur WebSocket source
    SOURCE_WS_PORT: '',         // port du serveur WebSocket source
    SOURCE_WS_PATH: '/',          // chemin WS s'il y en a (ex: '/ws'), sinon '/'
  
    // Base de données MySQL distante
    DB_HOST: '',     // remplacer par l'IP du serveur MySQL
    DB_PORT: 3306,                // port MySQL
    DB_USER: '',           // user MySQL
    DB_PASSWORD: '',   // mot de passe MySQL
    DB_NAME: '',       // nom de la base

    // Info table
    TABLE_NAME: '',
  
    // Ports locaux à utiliser pour l'API HTTP et le WebSocket server
    HTTP_PORT: 3000,
    WS_SERVER_PORT: 4000,         // port pour le WebSocket server interne (diffusion)
  };