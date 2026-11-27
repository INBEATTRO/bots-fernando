# bots-fernando

Tablero propio (Cloudflare) con los bots FERCHO de todos los brokers. Fase 1 (27-nov-2026).

- `index.js` — Worker: `POST /api/ingest` (recibe datos), `GET /api/resumen` (ranking), `GET /` (tablero).
- `schema.sql` — tablas de la base D1 `bots-fernando` (ya creadas).
- `REPORTERO_FERCHO.mq5` — servicio MQL5 de solo lectura que envía cada 10 min balance, posiciones y operaciones.

## Puesta en marcha
1. Cloudflare > Workers & Pages > Create > Import a repository > este repositorio (deploy automático en cada cambio).
2. Workers > bots-fernando > Settings > Variables and Secrets > secreto `CLAVE_INGESTA` (una clave larga inventada por ti).
3. Zero Trust > Access > Applications: proteger `bots-fernando.<subdominio>.workers.dev` con tu correo (la ruta `/api/ingest`
   queda fuera de Access porque la protege la clave).
4. En cada terminal: permitir la URL en Herramientas > Opciones > Asesores Expertos > WebRequest, compilar el servicio y agregarlo
   en Navegador > Servicios con la URL y la clave.

## Fases
2. Real vs simulado por motor y etiquetas con el criterio fijo. 3. Auditoría diaria con IA (Claude API, secreto en Cloudflare). 4. FTMO (con OK).
