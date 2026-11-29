-- bots-fernando · D1 (creada el 27-nov-2026, id f096d5c0-44b2-42f9-ae79-d0177ec248f8)
CREATE TABLE IF NOT EXISTS cuentas (cuenta TEXT PRIMARY KEY, broker TEXT, servidor TEXT, login INTEGER, real INTEGER, moneda TEXT, capital_inicial REAL, balance REAL, equidad REAL, actualizado TEXT);
CREATE TABLE IF NOT EXISTS fotos (cuenta TEXT, ts TEXT, balance REAL, equidad REAL, PRIMARY KEY (cuenta, ts));
CREATE TABLE IF NOT EXISTS deals (cuenta TEXT, ticket INTEGER, posicion INTEGER, tiempo TEXT, simbolo TEXT, tipo INTEGER, entrada INTEGER, volumen REAL, precio REAL, profit REAL, swap REAL, comision REAL, fee REAL, magic INTEGER, comentario TEXT, PRIMARY KEY (cuenta, ticket));
CREATE INDEX IF NOT EXISTS deals_magic ON deals (cuenta, magic, tiempo);
CREATE TABLE IF NOT EXISTS posiciones (cuenta TEXT, ticket INTEGER, simbolo TEXT, tipo INTEGER, volumen REAL, precio REAL, sl REAL, tp REAL, profit REAL, swap REAL, magic INTEGER, tiempo TEXT, PRIMARY KEY (cuenta, ticket));
CREATE TABLE IF NOT EXISTS bots (magic INTEGER PRIMARY KEY, bot TEXT, motor TEXT, activo TEXT, velocidad TEXT, min_ops INTEGER, pf_min REAL, nota TEXT);
CREATE TABLE IF NOT EXISTS diagnostico (fecha TEXT, ambito TEXT, magic INTEGER, ops INTEGER, gan INTEGER, neto REAL, pf REAL, acierto REAL, acierto_nec REAL, faltan INTEGER, estado TEXT, PRIMARY KEY (fecha, ambito, magic));
-- 28-nov-2026: actualizacion a pedido (clave 'pedido' = ultima vez que se pidieron datos desde la app)
CREATE TABLE IF NOT EXISTS estado (clave TEXT PRIMARY KEY, valor TEXT);
-- 29-nov-2026: bots puestos en los graficos (reportero v2.2)
CREATE TABLE IF NOT EXISTS activos (cuenta TEXT, ea TEXT, simbolo TEXT, tf TEXT, desde TEXT, visto TEXT, PRIMARY KEY (cuenta, ea, simbolo, tf));
CREATE TABLE IF NOT EXISTS terminales (cuenta TEXT PRIMARY KEY, algo INTEGER, graficos INTEGER, bots INTEGER, actualizado TEXT);
