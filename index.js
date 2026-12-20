// bots-fernando — tablero de los bots FERCHO de todos los brokers (v3.5, 18-dic-2026: reporte diario de la FT-3 v2.2, vista Freno)
// POST /api/ingest (cabecera X-Clave = secreto CLAVE_INGESTA): lo envia el servicio MQL5 de cada terminal
// GET  /api/resumen : cuentas, ranking por motor y cuenta, activos, curvas y comparacion de la misma entrada entre brokers
// GET  /api/historial : operaciones cerradas por dia (calendario y bitacora de cada bot y de cada motor)
// GET  /api/salud : estado diario de la FT-3 v2.2 por cuenta (caida desde el pico, freno, riesgo, ¿es normal?)
// GET  /            : tablero (instalable como app: /manifest.json + /sw.js)
// Los numeros los calcula este codigo con reglas fijas; la IA (fase 3) solo redacta.

const MOTORES = {
  11022026: ['FT-3', 'E1', 'Nasdaq'], 11022027: ['FT-3', 'E2', 'Nasdaq'], 11022028: ['FT-3', 'E3', 'Nasdaq'],
  11072026: ['FB-3', 'E1', 'Bitcoin'], 11072027: ['FB-3', 'E2', 'Bitcoin'], 11072028: ['FB-3', 'E3', 'Bitcoin'],
  11102026: ['FD-3', 'E1', 'US30'], 11102027: ['FD-3', 'E2', 'US30'], 11102028: ['FD-3', 'E3', 'US30'],
  11102036: ['FP-3', 'E1', 'S&P 500'], 11102037: ['FP-3', 'E2', 'S&P 500'], 11102038: ['FP-3', 'E3', 'S&P 500'],
  11122026: ['FO-3', 'E1', 'Oro'], 11122027: ['FO-3', 'E2', 'Oro'], 11122028: ['FO-3', 'E3', 'Oro'],
  11122036: ['FG-3', 'E1', 'GBPCAD'], 11122037: ['FG-3', 'E2', 'GBPCAD'], 11122038: ['FG-3', 'E3', 'GBPCAD'],
  11122046: ['FE-3', 'E1', 'Ethereum'], 11122047: ['FE-3', 'E2', 'Ethereum'], 11122048: ['FE-3', 'E3', 'Ethereum'],
  11152026: ['FK-8', 'cartera', 'Multidivisa'],
};
const corto = b => (b || '').split(/[\s.,]+/)[0] || b;   // "FTMO Global Markets Ltd" -> "FTMO"

const json = (o, s = 200) => new Response(JSON.stringify(o), { status: s, headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' } });

async function ingest(req, env) {
  if (!env.CLAVE_INGESTA || req.headers.get('X-Clave') !== env.CLAVE_INGESTA) return json({ ok: false, error: 'clave' }, 401);
  const d = await req.json();
  const c = d.cuenta || {};
  if (!c.broker || !c.login) return json({ ok: false, error: 'cuenta' }, 400);
  const id = `${c.broker}-${c.login}`;
  const ahora = new Date().toISOString();
  const st = [];
  st.push(env.DB.prepare(`INSERT INTO cuentas (cuenta, broker, servidor, login, real, moneda, capital_inicial, balance, equidad, actualizado)
      VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(cuenta) DO UPDATE SET servidor=?3, real=?5, moneda=?6,
      capital_inicial=COALESCE(?7, capital_inicial), balance=?8, equidad=?9, actualizado=?10`)
    .bind(id, c.broker, c.servidor || '', c.login, c.real ? 1 : 0, c.moneda || '', c.capital_inicial ?? null, c.balance, c.equidad, ahora));
  st.push(env.DB.prepare('INSERT OR REPLACE INTO fotos (cuenta, ts, balance, equidad) VALUES (?1,?2,?3,?4)')
    .bind(id, ahora.slice(0, 16), c.balance, c.equidad));
  for (const x of d.deals || []) {
    st.push(env.DB.prepare(`INSERT OR IGNORE INTO deals (cuenta, ticket, posicion, tiempo, simbolo, tipo, entrada, volumen, precio, profit, swap,
        comision, fee, magic, comentario) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)`)
      .bind(id, x.ticket, x.posicion, x.tiempo, x.simbolo, x.tipo, x.entrada, x.volumen, x.precio, x.profit, x.swap, x.comision, x.fee || 0, x.magic, x.comentario || ''));
  }
  st.push(env.DB.prepare('DELETE FROM posiciones WHERE cuenta = ?1').bind(id));
  for (const p of d.posiciones || []) {
    st.push(env.DB.prepare(`INSERT INTO posiciones (cuenta, ticket, simbolo, tipo, volumen, precio, sl, tp, profit, swap, magic, tiempo)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)`)
      .bind(id, p.ticket, p.simbolo, p.tipo, p.volumen, p.precio, p.sl, p.tp, p.profit, p.swap, p.magic, p.tiempo));
  }
  // v3.3: bots puestos en los graficos (reportero v2.2). Se guarda cuando se vio cada uno por ultima vez:
  // el que estaba y ya no aparece queda marcado como "falta" hasta 7 dias.
  if (Array.isArray(d.bots_activos)) {
    st.push(env.DB.prepare(`CREATE TABLE IF NOT EXISTS activos (cuenta TEXT, ea TEXT, simbolo TEXT, tf TEXT, desde TEXT, visto TEXT,
        PRIMARY KEY (cuenta, ea, simbolo, tf))`));
    st.push(env.DB.prepare(`CREATE TABLE IF NOT EXISTS terminales (cuenta TEXT PRIMARY KEY, algo INTEGER, graficos INTEGER, bots INTEGER, actualizado TEXT)`));
    st.push(env.DB.prepare(`INSERT INTO terminales (cuenta, algo, graficos, bots, actualizado) VALUES (?1,?2,?3,?4,?5)
        ON CONFLICT(cuenta) DO UPDATE SET algo=?2, graficos=?3, bots=?4, actualizado=?5`)
      .bind(id, d.terminal?.algo ? 1 : 0, d.terminal?.graficos ?? null, d.bots_activos.filter(b => b && b.ea).length, ahora));
    for (const b of d.bots_activos.filter(b => b && b.ea)) {   // sin nombre = grafico del Probador u otro sin EA real
      st.push(env.DB.prepare(`INSERT INTO activos (cuenta, ea, simbolo, tf, desde, visto) VALUES (?1,?2,?3,?4,?5,?5)
          ON CONFLICT(cuenta, ea, simbolo, tf) DO UPDATE SET visto=?5`).bind(id, b.ea || '', b.simbolo || '', b.tf || '', ahora));
    }
    st.push(env.DB.prepare("DELETE FROM activos WHERE cuenta = ?1 AND visto < ?2").bind(id, new Date(Date.now() - 7 * 86400e3).toISOString()));
  }
  for (let i = 0; i < st.length; i += 90) await env.DB.batch(st.slice(i, i + 90));
  return json({ ok: true, cuenta: id, deals: (d.deals || []).length, posiciones: (d.posiciones || []).length, bots: (d.bots_activos || []).length });
}


// --- actualizacion a pedido: la app deja un pedido, los reporteros preguntan (lectura barata) y solo entonces envian ---
async function leerPedido(env) {
  try { const r = await env.DB.prepare("SELECT valor FROM estado WHERE clave = 'pedido'").first(); return r ? r.valor : ''; }
  catch (e) { return ''; }                                     // tabla aun no creada: no hay pedido
}
async function pedir(env, origen = 'app') {
  const prev = await leerPedido(env), ahora = new Date().toISOString();
  if (prev && Date.now() - Date.parse(prev) < 60e3) return { ok: true, pedido: prev, nuevo: false };   // evita pedidos repetidos
  await env.DB.prepare('CREATE TABLE IF NOT EXISTS estado (clave TEXT PRIMARY KEY, valor TEXT)').run();
  await env.DB.batch([
    env.DB.prepare("INSERT INTO estado (clave, valor) VALUES ('pedido', ?1) ON CONFLICT(clave) DO UPDATE SET valor = ?1").bind(ahora),
    env.DB.prepare("INSERT INTO estado (clave, valor) VALUES ('origen', ?1) ON CONFLICT(clave) DO UPDATE SET valor = ?1").bind(origen)]);
  return { ok: true, pedido: ahora, nuevo: true };
}
async function estadoCuentas(env) {
  const { results } = await env.DB.prepare('SELECT cuenta, broker, real, actualizado FROM cuentas ORDER BY real DESC, broker').all();
  let origen = '';
  try { const r = await env.DB.prepare("SELECT valor FROM estado WHERE clave = 'origen'").first(); origen = r ? r.valor : ''; } catch (e) {}
  return { pedido: await leerPedido(env), origen, ahora: new Date().toISOString(), cuentas: results };
}

const ms = t => Date.parse(t.replace(' ', 'T') + 'Z');
const r2 = x => Math.round(x * 100) / 100;
const PF_MIN = 1.15;
const MIN_OPS = { rapido: 100, medio: 50, lento: 30 };

// estadisticas de una lista de operaciones cerradas (ordenadas por cierre): lo que muestra el informe de MT5 y el camino a real
function stats(L, cfg, nc = 1) {
  const n = L.length; let gan = 0, bg = 0, bp = 0, racha = 0, rmax = 0, gseg = 0, gmax = 0, acc = 0, pico = 0, dd = 0, horas = 0, nh = 0;
  let mejor = 0, peor = 0, comp = 0, vent = 0, ncomp = 0, nvent = 0; const curva = []; const xs = [];
  for (const p of L) {
    const v = p.neto; xs.push(v); acc += v; pico = Math.max(pico, acc); dd = Math.min(dd, acc - pico); curva.push(r2(acc));
    if (v > 0) { gan++; bg += v; racha = 0; gseg++; gmax = Math.max(gmax, gseg); } else { bp -= v; racha++; rmax = Math.max(rmax, racha); gseg = 0; }
    mejor = Math.max(mejor, v); peor = Math.min(peor, v);
    if (p.lado === 0) { ncomp++; comp += v; } else if (p.lado === 1) { nvent++; vent += v; }
    if (p.t0 && p.t1) { horas += (ms(p.t1) - ms(p.t0)) / 3600e3; nh++; }
  }
  const pf = bp > 0 ? bg / bp : (bg > 0 ? 99 : 0);
  const mg = gan ? bg / gan : 0, mp = n - gan ? bp / (n - gan) : 0, payoff = mp > 0 ? mg / mp : 0;
  const media = n ? acc / n : 0, sd = n > 1 ? Math.sqrt(xs.reduce((a, x) => a + (x - media) ** 2, 0) / (n - 1)) : 0;
  const desde = n ? (L[0].t0 || L[0].t1) : null, hasta = n ? L[n - 1].t1 : null;
  const semanas = desde ? Math.max(1, (Date.now() - ms(desde)) / (7 * 86400e3)) : 1, ops_sem = n / semanas;
  const ops_cta = ops_sem / nc, vel = cfg?.velocidad || (ops_cta >= 5 ? 'rapido' : ops_cta >= 1.5 ? 'medio' : 'lento');   // velocidad por cuenta
  const min_ops = cfg?.min_ops || MIN_OPS[vel], pf_min = cfg?.pf_min || PF_MIN;
  const nec = payoff > 0 ? pf_min / (pf_min + payoff) * 100 : null;      // acierto necesario para llegar al PF minimo con este pago medio
  const h = Math.floor(n / 2), L2 = L.slice(h), g2 = L2.filter(p => p.neto > 0).reduce((a, p) => a + p.neto, 0), p2 = -L2.filter(p => p.neto <= 0).reduce((a, p) => a + p.neto, 0);
  const pf2 = p2 > 0 ? g2 / p2 : (g2 > 0 ? 99 : 0);
  const faltan = Math.max(0, min_ops - n), eta = faltan && ops_sem > 0 ? new Date(Date.now() + faltan / ops_sem * 7 * 86400e3).toISOString().slice(0, 10) : null;
  let estado;
  if (n >= min_ops) estado = pf >= pf_min && acc > 0 && pf2 >= 1 ? 'candidato a real' : pf < 1 ? 'no rentable' : 'vigilar';
  else estado = pf >= pf_min && acc > 0 ? 'en camino' : (pf < 1 && n >= min_ops / 2 ? 'vigilar' : 'en prueba');
  const progreso = Math.round(Math.min(n / min_ops, 1) * 50 + (acc > 0 ? Math.min(pf / pf_min, 1) * 50 : 0));
  return { ops: n, gan, neto: r2(acc), pf: r2(pf), acierto: n ? r2(gan / n * 100) : 0, acierto_nec: nec === null ? null : r2(nec), payoff: r2(payoff),
    gan_media: r2(mg), perd_media: r2(mp), mejor: r2(mejor), peor: r2(peor), racha, racha_max: rmax, gan_seg_max: gmax, caida: r2(dd),
    recuperacion: dd < 0 ? r2(acc / -dd) : null, sharpe: sd > 0 ? r2(media / sd) : null, ops_semana: r2(ops_sem), horas_media: nh ? r2(horas / nh) : null,
    compras: ncomp, ventas: nvent, neto_compras: r2(comp), neto_ventas: r2(vent), pf_2a_mitad: r2(pf2), velocidad: vel, min_ops, pf_min,
    faltan, eta, estado, progreso, desde, hasta, curva };
}

async function datos(env) {
  const cuentas = (await env.DB.prepare('SELECT * FROM cuentas ORDER BY real DESC, broker').all()).results;
  const pos = (await env.DB.prepare(`SELECT cuenta, magic, posicion, MAX(simbolo) AS simbolo, MIN(CASE WHEN entrada=0 THEN tiempo END) AS t0,
        MAX(CASE WHEN entrada>=1 THEN tiempo END) AS t1, MAX(CASE WHEN entrada=0 THEN tipo END) AS lado, MAX(CASE WHEN entrada=0 THEN volumen END) AS vol,
        SUM(profit + swap + comision + fee) AS neto, MAX(entrada) AS cerrada
      FROM deals WHERE tipo IN (0,1) GROUP BY cuenta, magic, posicion`).all()).results;
  const abiertas = (await env.DB.prepare('SELECT cuenta, magic, COUNT(*) AS n, SUM(profit + swap) AS flot, MAX(simbolo) AS simbolo FROM posiciones GROUP BY cuenta, magic').all()).results;
  let bots = [];
  try { bots = (await env.DB.prepare('SELECT * FROM bots').all()).results; } catch (e) { }
  return { cuentas, pos, abiertas, bots: Object.fromEntries(bots.map(b => [b.magic, b])) };
}

function calcular({ cuentas, pos, abiertas, bots }) {
  const info = Object.fromEntries(cuentas.map(c => [c.cuenta, c]));
  const nombre = id => corto(info[id]?.broker) || id;
  const simb = {}; for (const p of pos) if (p.simbolo) simb[p.magic] = p.simbolo;
  const meta = m => {
    const b = bots[m];
    if (b) return [b.bot, b.motor || '', b.activo || simb[m] || ''];
    return MOTORES[m] || ['Bot ' + m, '', simb[m] || '?'];
  };
  const cerr = pos.filter(p => p.cerrada >= 1 && p.t1).sort((a, b) => a.t1 < b.t1 ? -1 : 1);
  const hoy = new Date().toISOString().slice(0, 10);
  for (const c of cuentas) {
    c.nombre = corto(c.broker);
    const L = cerr.filter(p => p.cuenta === c.cuenta);
    c.cerrado = r2(L.reduce((a, p) => a + p.neto, 0));
    c.hoy = r2(L.filter(p => p.t1.slice(0, 10) === hoy).reduce((a, p) => a + p.neto, 0));
    if (!c.capital_inicial || c.capital_inicial < c.balance * 0.2) c.capital_inicial = null;
    c.ganancia = c.capital_inicial ? r2(c.balance - c.capital_inicial) : null;
    c.ganancia_pct = c.capital_inicial ? r2((c.balance / c.capital_inicial - 1) * 100) : null;
    const dias = {}; for (const p of L) dias[p.t1.slice(0, 10)] = (dias[p.t1.slice(0, 10)] || 0) + p.neto;
    let acc = 0; const base = c.balance - c.cerrado;
    c.curva = Object.entries(dias).map(([d, v]) => { acc += v; return [d, r2(acc / base * 100)]; });
    c.flotante = r2(c.equidad - c.balance);
  }
  // ranking: cada motor en cada cuenta
  const grupos = {};
  for (const p of cerr.filter(p => p.magic > 0)) (grupos[p.cuenta + '|' + p.magic] ||= []).push(p);
  for (const a of abiertas.filter(a => a.magic > 0)) grupos[a.cuenta + '|' + a.magic] ||= [];
  const ab = Object.fromEntries(abiertas.map(a => [a.cuenta + '|' + a.magic, a]));
  const ranking = Object.entries(grupos).map(([k, L]) => {
    const [cuenta, mg] = k.split('|'); const magic = +mg; const m = meta(magic); const s = stats(L, bots[magic]);
    return { cuenta, broker: nombre(cuenta), real: info[cuenta]?.real || 0, magic, bot: m[0], motor: m[1], activo: m[2], ...s,
      abiertas: ab[k]?.n || 0, flotante: r2(ab[k]?.flot || 0) };
  }).sort((a, b) => b.neto - a.neto);
  // camino a real: cada motor sumando todas sus cuentas DEMO (y aparte lo que ya corre en real)
  const camino = {};
  for (const ambito of ['demo', 'real']) {
    const porMagic = {};
    for (const p of cerr.filter(p => p.magic > 0 && (info[p.cuenta]?.real ? 'real' : 'demo') === ambito)) (porMagic[p.magic] ||= []).push(p);
    camino[ambito] = Object.entries(porMagic).map(([mg, L]) => {
      const magic = +mg, m = meta(magic), s = stats(L, bots[magic], new Set(L.map(p => p.cuenta)).size);
      const cuentasM = [...new Set(L.map(p => p.cuenta))].map(id => ({ cuenta: id, broker: nombre(id), ops: L.filter(p => p.cuenta === id).length,
        neto: r2(L.filter(p => p.cuenta === id).reduce((a, p) => a + p.neto, 0)) }));
      const abiertasM = abiertas.filter(a => a.magic === magic && (info[a.cuenta]?.real ? 'real' : 'demo') === ambito);
      return { magic, bot: m[0], motor: m[1], activo: m[2], ...s, cuentas: cuentasM, abiertas: abiertasM.reduce((a, x) => a + x.n, 0),
        flotante: r2(abiertasM.reduce((a, x) => a + x.flot, 0)) };
    }).sort((a, b) => b.progreso - a.progreso || b.neto - a.neto);
  }
  // misma entrada en varios brokers
  const ent = pos.filter(p => p.magic > 0 && p.t0 && p.magic !== 11152026);
  const porCta = {}; for (const p of ent) (porCta[p.cuenta] ||= []).push(p);
  const ids = Object.keys(porCta).sort((a, b) => porCta[b].length - porCta[a].length);
  const ref = ids[0], desfase = {};
  for (const id of ids) {
    if (id === ref) { desfase[id] = 0; continue; }
    let mejor = 0, n0 = -1;
    for (let h = -6; h <= 6; h++) {
      let n = 0;
      for (const p of porCta[id]) if (porCta[ref].some(q => q.magic === p.magic && Math.abs(ms(p.t0) + h * 3600e3 - ms(q.t0)) <= 10 * 60e3)) n++;
      if (n > n0 || (n === n0 && Math.abs(h) < Math.abs(mejor))) { n0 = n; mejor = h; }
    }
    desfase[id] = n0 >= 3 ? mejor : 0;
  }
  const grs = [];
  for (const p of ent.map(p => ({ ...p, t: ms(p.t0) + desfase[p.cuenta] * 3600e3 })).sort((a, b) => a.t - b.t)) {
    let gr = grs.find(x => x.magic === p.magic && x.lado === p.lado && Math.abs(x.t - p.t) <= 30 * 60e3 && !(p.cuenta in x.res));
    if (!gr) grs.push(gr = { magic: p.magic, lado: p.lado, t: p.t, res: {} });
    gr.res[p.cuenta] = p.cerrada >= 1 ? r2(p.neto) : null;
  }
  const activos = {}; for (const p of ent) (activos[p.magic] ||= new Set()).add(p.cuenta);
  const comparar = {};
  for (const gr of grs) {
    const k = gr.magic, m = meta(k);
    const c = comparar[k] || (comparar[k] = { magic: k, bot: m[0], motor: m[1], activo: m[2], cuentas: [...activos[k]], senales: 0, en_todas: 0, neto: {}, comun: {} });
    c.senales++;
    const todas = c.cuentas.every(id => id in gr.res); if (todas) c.en_todas++;
    if (todas && Object.values(gr.res).every(v => v !== null)) for (const [id, v] of Object.entries(gr.res)) c.comun[id] = r2((c.comun[id] || 0) + v);
    for (const [id, v] of Object.entries(gr.res)) if (v !== null) c.neto[id] = r2((c.neto[id] || 0) + v);
  }
  const senales = grs.filter(gr => Object.keys(gr.res).length >= 2).slice(-80).reverse().map(gr => {
    const m = meta(gr.magic);
    return { fecha: new Date(gr.t).toISOString().slice(0, 16).replace('T', ' '), bot: m[0], motor: m[1], activo: m[2], lado: gr.lado === 0 ? 'Compra' : 'Venta', res: gr.res };
  });
  return { generado: new Date().toISOString(), referencia_hora: ref ? nombre(ref) : null, desfase, cuentas, ranking, camino,
    comparar: Object.values(comparar).filter(c => c.cuentas.length >= 2), senales, nombres: Object.fromEntries(cuentas.map(c => [c.cuenta, c.nombre])),
    reglas: { pf_min: PF_MIN, min_ops: MIN_OPS } };
}

// bots activos por terminal: lo que hay puesto en los graficos, lo que falto en el ultimo reporte y lo que no esta en el catalogo
async function botsActivos(env, catalogo) {
  let filas = [], terms = [];
  try {
    filas = (await env.DB.prepare('SELECT * FROM activos ORDER BY cuenta, ea').all()).results;
    terms = (await env.DB.prepare('SELECT * FROM terminales').all()).results;
  } catch (e) { return { terminales: [], bots: [] }; }
  const ult = Object.fromEntries(terms.map(t => [t.cuenta, t.actualizado]));
  const codigos = new Set(Object.values(catalogo).map(b => b.bot).concat(Object.values(MOTORES).map(x => x[0])));
  const bots = filas.map(f => {
    const m = /([A-Z]{2}-\d+)/.exec(f.ea), codigo = m ? m[1] : null;
    const corre = ult[f.cuenta] && f.visto >= ult[f.cuenta];
    const v = /_v(\d+)_(\d+)/.exec(f.ea);
    return { cuenta: f.cuenta, ea: f.ea, simbolo: f.simbolo, tf: f.tf, codigo, version: v ? v[1] + '.' + v[2] : null,
      registrado: !!codigo && codigos.has(codigo), estado: corre ? 'activo' : 'falta', desde: f.desde, visto: f.visto };
  });
  return { terminales: terms, bots };
}

// v3.4 (12-dic-2026): historial dia a dia de cada bot y de cada motor (calendario y bitacora).
// No cambia la base de datos: se arma con las operaciones cerradas que ya llegan (tabla deals).
// El motor de cada operacion sale de su numero magico (catalogo MOTORES o tabla bots).
// El dia de cada operacion es el de su CIERRE en la hora del servidor de referencia (la misma que usa Comparar),
// asi una misma operacion cae el mismo dia en todos los brokers.
async function historial(env) {
  const base = await datos(env);
  const R = calcular(base);
  const simb = {}; for (const p of base.pos) if (p.simbolo) simb[p.magic] = p.simbolo;
  const meta = m => {
    const b = base.bots[m];
    if (b) return [b.bot, b.motor || '', b.activo || simb[m] || ''];
    return MOTORES[m] || ['Bot ' + m, '', simb[m] || '?'];
  };
  const idx = {}; R.cuentas.forEach((c, i) => { idx[c.cuenta] = i; });
  const iso = t => new Date(t).toISOString().slice(0, 16).replace('T', ' ');
  const ops = [], motores = {};
  for (const p of base.pos) {
    if (!(p.magic > 0) || !(p.cerrada >= 1) || !p.t1 || !(p.cuenta in idx)) continue;
    const h = (R.desfase[p.cuenta] || 0) * 3600e3, c1 = iso(ms(p.t1) + h);
    motores[p.magic] ||= meta(p.magic);
    // [cuenta (indice), magic, dia, hora apertura, hora cierre, lado (0 compra / 1 venta), neto $, lotes, simbolo]
    ops.push([idx[p.cuenta], p.magic, c1.slice(0, 10), p.t0 ? iso(ms(p.t0) + h) : null, c1, p.lado, r2(p.neto), p.vol ?? null, p.simbolo || '']);
  }
  ops.sort((a, b) => a[4] < b[4] ? -1 : a[4] > b[4] ? 1 : 0);
  // bots puestos ahora en los graficos (por codigo, p. ej. FT-3) en cada cuenta
  const A = await botsActivos(env, base.bots), instalados = {};
  for (const b of A.bots) if (b.codigo && b.estado === 'activo') (instalados[b.codigo] ||= []).includes(b.cuenta) || instalados[b.codigo].push(b.cuenta);
  return { generado: new Date().toISOString(), referencia_hora: R.referencia_hora,
    cuentas: R.cuentas.map(c => ({ cuenta: c.cuenta, nombre: c.nombre, real: c.real })), motores, instalados, ops };
}

async function resumen(env) {
  const base = await datos(env);
  const R = calcular(base);
  R.activos = await botsActivos(env, base.bots);
  try {
    R.diario = (await env.DB.prepare("SELECT * FROM diagnostico WHERE fecha >= date('now','-45 day') ORDER BY fecha").all()).results;
  } catch (e) { R.diario = []; }
  return R;
}

// foto diaria (Cron 23:55 Lima): estado de cada motor, para ver la evolucion y los cambios
async function fotoDiaria(env) {
  const R = calcular(await datos(env));
  const fecha = new Date(Date.now() - 5 * 3600e3).toISOString().slice(0, 10);   // fecha de Lima
  const st = [];
  for (const amb of ['demo', 'real']) for (const c of R.camino[amb]) {
    st.push(env.DB.prepare(`INSERT OR REPLACE INTO diagnostico (fecha, ambito, magic, ops, gan, neto, pf, acierto, acierto_nec, faltan, estado)
      VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)`).bind(fecha, amb, c.magic, c.ops, c.gan, c.neto, c.pf, c.acierto, c.acierto_nec, c.faltan, c.estado));
  }
  for (let i = 0; i < st.length; i += 90) await env.DB.batch(st.slice(i, i + 90));
  return { fecha, filas: st.length };
}

const ESPERADO_V22 = {"fuente":"v2.2 E1 nuevo + E3, freno por pico, 1 % = 100 USD, costos; Pepperstone US100 M1 2017-09 a 2026-12-11; Monte Carlo 3.000 caminos por celda, bloques de 5 días hábiles","riesgo_base":100,"piso":9000,"umbral_colchon":9150,"caida_pct":{"50":284,"75":445,"90":558,"95":621,"97.5":699,"99":839},"veces_por_anio":{"100":3.23,"200":2.39,"300":1.56,"400":0.83,"500":0.42,"700":0.31,"900":0.1},"dias_pos":{"total":42.2,"p10_30d":26.7,"p50_30d":42.9,"p90_30d":57.1},"semana_R":{"media":0.1,"p10":-1.13,"p50":-0.0,"p90":1.33,"pos":49.5},"prob_toca":{"saldos":[9150,9200,9250,9300,9350,9400,9450,9500,9550,9600,9650,9700,9750,9800,9850,9900,9950,10000,10050,10100,10150,10200,10250,10300,10350,10400,10450,10500,10550],"caidas":[0,50,100,150,200,300,400,600],"d30":[[94.5,94.2,93.6,94.8,94.1,93.2,90.8,89.8],[78.5,77.6,77.5,76.6,78.3,70.6,66.1,65.2],[64.5,64.5,64.3,64.2,59.2,44.5,42.8,42.1],[54.6,53.6,54.4,49.0,39.6,27.5,27.7,25.6],[43.6,41.9,38.8,33.1,24.5,15.1,15.0,14.2],[34.0,32.7,26.3,20.1,13.0,8.7,7.3,8.3],[26.2,23.2,14.3,11.3,6.4,4.2,3.7,4.3],[17.2,14.1,7.9,5.6,3.1,1.8,1.5,1.6],[11.3,8.0,4.1,2.5,1.3,0.6,0.7,0.5],[5.9,4.3,2.2,1.0,0.6,0.2,0.2,0.3],[3.2,1.9,1.1,0.5,0.3,0.1,0.1,0.1],[1.6,1.3,0.2,0.1,0.1,0.0,0.0,0.0],[0.7,0.4,0.2,0.1,0.0,0.0,0.0,0.0],[0.2,0.1,0.0,0.0,0.0,0.0,0.0,0.0],[0.1,0.3,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.1,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]],"d90":[[96.5,96.0,96.0,96.6,95.8,96.3,95.0,92.8],[85.2,85.7,84.5,85.1,86.1,83.4,79.9,76.1],[75.2,75.3,74.4,75.9,76.0,69.4,63.5,59.3],[68.1,67.2,68.2,66.2,63.6,56.1,48.8,44.3],[58.9,58.4,57.5,57.9,52.6,41.8,36.5,33.5],[50.9,50.2,50.7,47.8,40.6,31.0,26.5,26.2],[43.9,44.3,37.6,36.5,29.3,22.9,18.6,19.7],[34.9,34.1,28.9,27.3,22.5,14.9,13.7,13.9],[28.4,26.3,23.6,18.3,15.3,10.7,9.8,8.9],[23.1,19.9,16.4,12.7,10.0,7.3,6.3,5.7],[16.4,14.3,11.0,9.8,6.9,4.7,4.3,4.3],[12.1,11.3,7.4,6.1,3.7,3.2,2.6,3.0],[7.0,6.8,4.8,3.5,3.1,2.5,1.6,1.8],[5.7,4.3,3.1,2.6,1.7,1.1,1.0,1.2],[3.7,2.9,1.8,1.2,0.9,1.0,0.7,0.7],[2.5,1.9,1.3,0.8,0.7,0.4,0.3,0.4],[1.2,1.5,0.6,0.6,0.6,0.2,0.1,0.3],[0.8,0.6,0.2,0.5,0.2,0.2,0.2,0.1],[0.4,0.4,0.2,0.2,0.1,0.1,0.0,0.0],[0.3,0.2,0.2,0.0,0.0,0.0,0.1,0.0],[0.1,0.2,0.1,0.0,0.0,0.0,0.1,0.0],[0.2,0.1,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]],"d365":[[97.5,97.2,97.1,97.6,96.8,97.5,96.9,95.2],[88.8,89.2,88.8,89.1,89.9,88.3,88.2,83.8],[81.6,80.8,80.3,81.3,82.3,79.2,76.4,73.5],[75.9,74.9,76.6,74.2,74.1,72.3,68.2,60.6],[68.9,68.4,66.9,68.9,66.8,63.7,58.6,52.0],[62.3,62.0,62.8,62.7,60.1,54.5,49.9,44.7],[56.9,58.0,54.6,54.6,51.7,48.1,43.3,38.0],[49.8,49.9,48.0,48.3,46.3,40.3,35.6,31.4],[44.4,44.1,43.8,41.5,37.8,34.2,30.4,25.2],[40.0,38.1,37.5,34.2,33.7,28.8,26.1,20.3],[35.1,33.8,30.7,30.8,27.0,23.0,19.9,16.6],[29.9,30.0,27.2,24.2,22.7,19.7,17.3,14.6],[23.8,24.1,21.8,20.8,18.7,16.6,13.9,10.4],[20.0,20.0,18.6,17.1,15.0,13.2,10.2,10.7],[17.3,15.8,14.7,14.0,12.1,9.9,9.1,7.2],[14.3,14.0,12.7,10.6,10.3,8.7,7.4,5.9],[11.1,10.7,9.9,9.1,7.8,6.3,5.7,5.9],[10.2,8.5,8.3,7.5,6.8,5.6,5.0,3.5],[8.0,7.0,6.9,5.6,5.6,4.8,3.9,3.0],[5.6,6.3,4.5,5.1,3.9,3.3,3.4,2.4],[5.4,5.1,3.6,2.7,3.3,2.9,2.2,2.1],[3.9,3.5,3.4,3.4,2.5,2.1,1.9,1.6],[2.7,2.8,2.3,2.1,2.1,1.4,1.3,1.1],[2.8,2.0,2.1,1.8,1.4,1.3,1.2,0.9],[1.6,1.8,1.6,1.1,1.2,0.8,0.7,0.9],[1.5,1.0,1.0,1.1,0.9,0.8,0.8,0.4],[0.8,0.8,1.0,0.9,0.6,0.5,0.4,0.6],[1.2,0.6,0.5,0.5,0.5,0.2,0.3,0.2],[0.5,0.8,0.6,0.5,0.4,0.4,0.4,0.3]]}};
// --- v3.5 (propuesta 18-dic-2026): reporte diario de la FT-3 v2.2 ("¿esto es normal?") ---
// Mide cada cuenta con las mismas reglas del EA v2.2: riesgo = min(100 x factor, (saldo - piso) / 6);
// factor 100 % / 50 % / 25 % cuando la caída desde el pico es < 100 / < 200 / >= 200 USD; vuelve a 100 % solo con pico nuevo.
// Lo esperado (percentiles, días positivos, probabilidades) viene de la simulación 2017-2026 con costos (ESPERADO_V22).
const FT3 = { 11022026: 'E1', 11022027: 'E2', 11022028: 'E3' };
const BASE_R = 100;

function interp(xs, ys, x) {               // interpolación lineal con tope en los extremos
  if (x <= xs[0]) return ys[0];
  for (let i = 1; i < xs.length; i++) if (x <= xs[i]) return ys[i - 1] + (ys[i] - ys[i - 1]) * (x - xs[i - 1]) / (xs[i] - xs[i - 1]);
  return ys[ys.length - 1];
}
function bilineal(xs, ys, M, x, y) {       // M[i][j]: fila = saldo xs[i], columna = caída ys[j]
  const fila = M.map(r => interp(ys, r, y));
  return interp(xs, fila, x);
}
function percentilCaida(c) {               // en qué percentil de los días simulados está esta caída
  const P = ESPERADO_V22.caida_pct, ps = Object.keys(P).map(Number).sort((a, b) => a - b);
  const xs = [0, ...ps.map(p => P[String(p)])], ys = [0, ...ps];
  return c >= xs[xs.length - 1] ? 99.5 : interp(xs, ys, c);
}
function vecesAnio(c) {
  const V = ESPERADO_V22.veces_por_anio, xs = Object.keys(V).map(Number).sort((a, b) => a - b);
  return c < xs[0] ? null : interp(xs, xs.map(x => V[String(x)]), c);
}
const diaDe = t => (t || '').slice(0, 10);
function lunesDe(d) { const x = new Date(d + 'T12:00:00Z'); const w = (x.getUTCDay() + 6) % 7; return new Date(x - w * 86400e3).toISOString().slice(0, 10); }

async function configV22(env, c) {          // por cuenta en la tabla estado, clave 'v22:<cuenta>' = {"desde":"AAAA-MM-DD","solo":true,"capital":10000,"piso":9000}
  let cfg = {};
  try { const r = await env.DB.prepare("SELECT valor FROM estado WHERE clave = ?1").bind('v22:' + c.cuenta).first(); if (r) cfg = JSON.parse(r.valor); } catch (e) { }
  const solo = cfg.solo ?? !c.real;          // FTMO: saldo de la cuenta; demos con otros bots: saldo propio del bot desde 'desde'
  const capital = cfg.capital ?? 10000;
  return { desde: cfg.desde || '2026-12-18', solo, capital, piso: cfg.piso ?? (solo ? capital - 1000 : 9000), configurada: !!cfg.desde };
}

async function saludCuenta(env, c, hoy) {
  const cfg = await configV22(env, c);
  const D = (await env.DB.prepare(`SELECT tiempo, magic, entrada, profit + swap + comision + fee AS neto FROM deals
      WHERE cuenta = ?1 AND tiempo >= ?2 ORDER BY tiempo`).bind(c.cuenta, cfg.desde).all()).results;
  const ft3 = D.filter(x => FT3[x.magic]);
  const totalCta = D.reduce((a, x) => a + x.neto, 0), totalBot = ft3.reduce((a, x) => a + x.neto, 0);
  const inicio = cfg.solo ? cfg.capital : c.balance - totalCta;
  const saldo = cfg.solo ? cfg.capital + totalBot : c.balance;
  // saldo al cierre de cada día y pico (el EA mide el pico en cada cierre; aquí, cierre a cierre)
  let s = inicio, pico = inicio; const curva = [], diasOps = {};
  for (const x of (cfg.solo ? ft3 : D)) {
    s += x.neto; pico = Math.max(pico, s);
    const d = diaDe(x.tiempo), u = curva[curva.length - 1];
    if (u && u.dia === d) { u.saldo = s; u.pico = pico; } else curva.push({ dia: d, saldo: s, pico });
  }
  for (const x of ft3) if (x.entrada >= 1) { const d = diaDe(x.tiempo); diasOps[d] = (diasOps[d] || 0) + x.neto; }
  const caida = Math.max(0, pico - saldo);
  const factor = caida < 100 ? 1 : caida < 200 ? 0.5 : 0.25;
  const colchon = (saldo - cfg.piso) / 6;
  const riesgo = Math.max(0, Math.min(BASE_R * factor, colchon));
  // R en unidades de 100 USD (el 1 % obligatorio), por motor
  const lunes = lunesDe(hoy), motores = {};
  let rDia = 0, rSem = 0, rTot = 0;
  for (const x of ft3) {
    const m = FT3[x.magic], r = x.neto / BASE_R, d = diaDe(x.tiempo);
    const M = motores[m] = motores[m] || { dia: 0, semana: 0, total: 0, ops: 0 };
    M.total += r; rTot += r; if (x.entrada >= 1) M.ops++;
    if (d >= lunes) { M.semana += r; rSem += r; }
    if (d === hoy) { M.dia += r; rDia += r; }
  }
  for (const m in motores) for (const k of ['dia', 'semana', 'total']) motores[m][k] = r2(motores[m][k]);
  // días positivos de los últimos 30 días corridos (solo días con cierres de la FT-3)
  const hace30 = new Date(Date.parse(hoy + 'T12:00:00Z') - 30 * 86400e3).toISOString().slice(0, 10);
  const d30 = Object.entries(diasOps).filter(([d]) => d > hace30);
  const pos30 = d30.length ? Math.round(d30.filter(([, v]) => v > 0).length / d30.length * 100) : null;
  // ¿es normal? y probabilidad de quedar casi sin margen (saldo <= piso + 150: riesgo bajo 25 USD)
  const P = ESPERADO_V22.prob_toca, rel = saldo - (cfg.piso - 9000);
  const prob = rel <= 9150 ? { d30: 100, d90: 100, d365: 100 } :
    { d30: r2(bilineal(P.saldos, P.caidas, P.d30, rel, caida)), d90: r2(bilineal(P.saldos, P.caidas, P.d90, rel, caida)), d365: r2(bilineal(P.saldos, P.caidas, P.d365, rel, caida)) };
  const pct = Math.round(percentilCaida(caida) * 10) / 10, veces = vecesAnio(caida);
  const lectura = caida < 1 ? 'en pico' : pct < 75 ? 'normal' : pct < 95 ? 'alta pero esperable' : 'fuera de lo normal';
  const flot = (await env.DB.prepare('SELECT COUNT(*) AS n, SUM(profit + swap) AS f FROM posiciones WHERE cuenta = ?1 AND magic IN (11022026,11022027,11022028)').bind(c.cuenta).first()) || {};
  const alertas = [];
  if (pct >= 95) alertas.push(`Caída de ${Math.round(caida)} USD: más que el 95 % de los días simulados`);
  if (factor === 0.25) alertas.push('Riesgo al 25 %: vuelve al 100 % solo con un pico nuevo');
  if (saldo - cfg.piso <= 150) alertas.push(`Saldo a ${Math.round(saldo - cfg.piso)} USD del piso: manda el colchón y el riesgo baja de 25 USD`);
  if (pos30 !== null && d30.length >= 8 && pos30 < ESPERADO_V22.dias_pos.p10_30d) alertas.push(`Días positivos en 30 días: ${pos30} % (lo normal es ${ESPERADO_V22.dias_pos.p50_30d} %)`);
  if (cfg.solo && c.equidad - c.balance < -2 * BASE_R) alertas.push('La equidad de la cuenta está más de 200 USD bajo el balance');
  return {
    cuenta: c.cuenta, broker: corto(c.broker), real: !!c.real, config: cfg, fecha: hoy,
    saldo: r2(saldo), pico: r2(pico), caida: r2(caida), caida_pct_capital: r2(caida / 100), factor, riesgo: r2(riesgo), margen_piso: r2(saldo - cfg.piso),
    R: { dia: r2(rDia), semana: r2(rSem), total: r2(rTot) }, motores,
    dias_pos_30: pos30, dias_con_ops_30: d30.length, esperado_dias_pos: ESPERADO_V22.dias_pos,
    percentil_caida: pct, veces_por_anio: veces === null ? null : r2(veces), lectura, prob_sin_margen: prob,
    abiertas: flot.n || 0, flotante: r2(flot.f || 0), equidad: c.equidad, alertas, curva: curva.slice(-60),
  };
}

async function salud(env) {
  const cuentas = (await env.DB.prepare('SELECT * FROM cuentas ORDER BY real DESC, broker').all()).results;
  const hoy = new Date(Date.now() + 2 * 3600e3).toISOString().slice(0, 10);   // fecha del servidor del bróker (UTC+2)
  const out = [];
  for (const c of cuentas) {
    const n = await env.DB.prepare('SELECT COUNT(*) AS n FROM deals WHERE cuenta = ?1 AND magic IN (11022026,11022027,11022028)').bind(c.cuenta).first();
    if (n && n.n) out.push(await saludCuenta(env, c, hoy));
  }
  return { generado: new Date().toISOString(), esperado: { fuente: ESPERADO_V22.fuente, caida_pct: ESPERADO_V22.caida_pct, dias_pos: ESPERADO_V22.dias_pos, semana_R: ESPERADO_V22.semana_R }, cuentas: out };
}

async function guardarSalud(env, fecha) {   // una fila por cuenta y día (Cron 05:15 Lima, junto a la foto)
  const S = await salud(env);
  await env.DB.prepare('CREATE TABLE IF NOT EXISTS salud (fecha TEXT, cuenta TEXT, datos TEXT, PRIMARY KEY (fecha, cuenta))').run();
  const st = S.cuentas.map(x => { const { curva, ...resto } = x;
    return env.DB.prepare('INSERT OR REPLACE INTO salud (fecha, cuenta, datos) VALUES (?1,?2,?3)').bind(fecha, x.cuenta, JSON.stringify(resto)); });
  if (st.length) await env.DB.batch(st);
  return st.length;
}

const MANIFEST = JSON.stringify({ name: 'Bots FERCHO', short_name: 'FERCHO', start_url: '/', display: 'standalone',
  background_color: '#0e1016', theme_color: '#0e1016', lang: 'es',
  icons: [{ src: '/icon-192.png', sizes: '192x192', type: 'image/png' }, { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'any maskable' }] });
const SW = `self.addEventListener('install',e=>self.skipWaiting());self.addEventListener('activate',e=>self.clients.claim());
self.addEventListener('fetch',e=>{if(e.request.mode==='navigate'){e.respondWith(fetch(e.request).catch(()=>new Response('Sin conexion',{headers:{'content-type':'text/plain; charset=utf-8'}})))}});`;
const ICON192 = 'iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAIAAADdvvtQAAACGUlEQVR42u3crQ3CQBiA4StBExSyM7BCFRhGIVgMqgZLOgoGFCswQydBYAiqf1xL+zz+rkl58x0J4ZLFchWgqZlXgIAQEAJCQCAgBISAEBAICAEhIAQEAkJACAgBgYAQEAJCQAgIBISAEBACAgEhIATEmM29ghFYP451lzyzcyePTlzvMrV0us3IEYaAjJ/+dhAQAkJACAgBgYAQEAJCQCAgBISAEBAICAEhIAQEAkJACAgBISAQEAJCQAgIgts5wkRvzBDQRP+y/l74Xxk5whCQGzMEhAmEgEBACAgBISAQEAJCQAgIBISAEBACAgEhIASEgBAQCAgBISAEBAJCQASXKwxIWWzqLkn3d5UIqEk6nwtl5AhDQNHHT4c7CAgEhIAQEAICASEgBISAEBAICAEhIAQEAkJACAgBgYAQEAJCQCAgBISAEBDB5Qq9KnfbukvS680nJ6Am6XwulJEjDAFFHz8d7oAJhIAQEAICASEgBISAQEAICAEhIBAQAkJACAgEhIAQEAJCQCAgBISAEFAk7f+YXH2HdH9v+6zKOzyzc8tnVd8h5rNMIH4iWSxXYTK3c5TF5nez58v6cYw2D2I+a3AB4TsQAgIBISAEhIBAQISh39J6yi/e4Djkp4MJhCMMARH8mAomEAJCQAgIBISAEBACAgEhIASEgBAQCAgBISAEBAJCQAgIAYGAEBACQkAgIASEgBiJF82mRiq9fXOwAAAAAElFTkSuQmCC';
const ICON512 = 'iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAIAAAB7GkOtAAAG20lEQVR42u3ZsW3CQBSAYTtybblyyQysQAUNo6C0bqhoaCNGoYGKFTyDJ0nrykUUuDu/71sgp0f0/juo266vAIjnywgABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAAAQBAAAAQAAAEAAABAEAAABAAAAQAgPw1RgAUZ/sa0h5g3F1XMMa67Xr/TIDVHzADAgBY/UEz4DcAwPZf7dkEALD9NUAAABAAwPU/+CNAAAC8AABcqyM9AgQAwAsAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAAATACAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAACa4wAMrR9DWkPMO6uPgUBAGKt/vkxZEAAgECrXwYqvwEAwbd/EWdDAMD21wAEAAABANd/jwAEAAABANdqjwAEAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAEAAjABAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABABAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAgusYISGK67dMeYHN6+hQQAIi1+ufHkAEEAAKtfhmAym8ABN/+RZwNBADbXwNAAAAQAFz/PQJAAAAQAFyrPQJAAAAQAAAEAAABABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAACWNEbwJtPxkPYAm/vDpwAIQKzVPz+GDAACEGj1ywBQ+Q0g+PYv4myAANj+GgAIAAAC4PrvEQAIAAAC4FrtEQAIAAACAIAAACAAAAgAAAIAIABGACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAArMTm/nDapb94epY0n4+fdtxdC5rP509rPgIAgAC4Vhd4zlIeAanOWcq1MdU5zUcAiPVVlUrZbuYjANar9Wp9YD7vUrddbwr/ZToexGlpPre9OC3YvgbL13wEQAbW/DTJKgMZPk2yWnMZbjfzEQAZKP5bqeQZyPxbqeRrLvPVZj4CAEDlR2AABAAAAQBAAAAQAAAEAEAAABAAAAQAAAEAQAAAEAAABAAAAQBAAAAQAAAEAAABAEAAABAAAN6syfx858uPDwko1OX87QUAgAAAIAAACAAAAgCAAAAgAAAIAAACAMCf1W3XmwKAFwAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAQI5+AWjnreVbc4sAAAAAAElFTkSuQmCC';
const png = b64 => new Response(Uint8Array.from(atob(b64), c => c.charCodeAt(0)), { headers: { 'content-type': 'image/png', 'cache-control': 'public, max-age=86400' } });


export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    try {
      if (u.pathname === '/api/ingest' && req.method === 'POST') return await ingest(req, env);
      if (u.pathname === '/api/resumen') return json(await resumen(env));
      if (u.pathname === '/api/historial') return json(await historial(env));
      if (u.pathname === '/api/salud') return json(await salud(env));
      if (u.pathname === '/api/foto' && req.method === 'POST') {
        if (!env.CLAVE_INGESTA || req.headers.get('X-Clave') !== env.CLAVE_INGESTA) return json({ ok: false, error: 'clave' }, 401);
        return json(await fotoDiaria(env));
      }
      if (u.pathname === '/api/pedido') return json({ pedido: await leerPedido(env) });
      if (u.pathname === '/api/pedir' && req.method === 'POST') return json(await pedir(env));
      if (u.pathname === '/api/estado') return json(await estadoCuentas(env));
      if (u.pathname === '/manifest.json') return new Response(MANIFEST, { headers: { 'content-type': 'application/manifest+json' } });
      if (u.pathname === '/sw.js') return new Response(SW, { headers: { 'content-type': 'text/javascript' } });
      if (u.pathname === '/icon-192.png') return png(ICON192);
      if (u.pathname === '/icon-512.png') return png(ICON512);
      if (u.pathname === '/' || u.pathname === '/index.html') return new Response(PAGINA, { headers: { 'content-type': 'text/html; charset=utf-8' } });
      return json({ error: 'no existe' }, 404);
    } catch (e) {
      return json({ ok: false, error: String(e) }, 500);
    }
  },
  async scheduled(evento, env, ctx) {
    // 10:00 UTC (05:00 Lima): barrido diario, pide datos a los terminales; 10:15 UTC (05:15 Lima): foto del dia (diagnostico)
    if (evento.cron === '0 10 * * *') ctx.waitUntil(pedir(env, 'barrido 5:00'));
    else ctx.waitUntil(fotoDiaria(env).then(r => guardarSalud(env, r.fecha)));
  },
};

const PAGINA = `<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#0e1016"><link rel="manifest" href="/manifest.json"><link rel="icon" href="/icon-192.png">
<link rel="apple-touch-icon" href="/icon-192.png"><title>Bots FERCHO</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
:root{--f:#0e1016;--p:#161a23;--p2:#1d2230;--b:#2a3040;--t:#e8ebf2;--s:#8b93a7;--v:#3ecf8e;--r:#f05d5e;--n:#f0a35d;--a:#6aa6ff;--m:#c77dff}
*{box-sizing:border-box}body{margin:0;background:var(--f);color:var(--t);font:15px/1.45 system-ui,Segoe UI,Roboto,sans-serif;padding-bottom:78px}
header{padding:14px 16px 6px;display:flex;justify-content:space-between;align-items:center;gap:8px}
h1{font-size:19px;margin:0}h2{font-size:13px;margin:22px 0 10px;color:var(--s);font-weight:600;text-transform:uppercase;letter-spacing:.05em}
main{padding:0 16px;max-width:1100px;margin:auto}.s{color:var(--s);font-size:12px}.v{color:var(--v)}.r{color:var(--r)}.n{color:var(--n)}
.chips{display:flex;gap:8px;overflow-x:auto;padding:4px 0 8px}.chip{flex:none;padding:6px 12px;border-radius:20px;border:1px solid var(--b);background:var(--p);color:var(--t);font-size:13px}
.chip.on{background:var(--a);border-color:var(--a);color:#06101f;font-weight:600}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px}
.card{background:var(--p);border:1px solid var(--b);border-radius:14px;padding:12px}.card .big{font-size:22px;font-weight:700;margin:2px 0}
.tag{display:inline-block;padding:1px 8px;border-radius:9px;font-size:11px;border:1px solid var(--b);color:var(--s);white-space:nowrap}
.tag.real{color:var(--n);border-color:var(--n)}
.e-candidato{color:#06101f;background:var(--v);border-color:var(--v)}.e-camino{color:var(--v);border-color:var(--v)}
.e-vigilar{color:var(--n);border-color:var(--n)}.e-no{color:var(--r);border-color:var(--r)}.e-prueba{color:var(--s)}
.box{background:var(--p);border:1px solid var(--b);border-radius:14px;padding:12px}
.list .it{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:10px 4px;border-bottom:1px solid var(--b)}
.list .it:last-child{border:0}.it .t1{font-weight:600}.it .t2{font-size:12px;color:var(--s)}.it .val{text-align:right;font-weight:700;white-space:nowrap}
.pos{display:inline-block;width:26px;height:26px;border-radius:50%;background:var(--p2);text-align:center;line-height:26px;font-size:12px;margin-right:8px;flex:none}
.sig{display:grid;grid-template-columns:1fr auto;gap:4px 10px;padding:10px 4px;border-bottom:1px solid var(--b)}.sig:last-child{border:0}
.res{display:flex;gap:6px;flex-wrap:wrap}.res span{background:var(--p2);border-radius:8px;padding:2px 8px;font-size:13px}
nav{position:fixed;bottom:0;left:0;right:0;background:#121520ee;border-top:1px solid var(--b);display:flex;justify-content:space-around;padding:8px 2px calc(8px + env(safe-area-inset-bottom));backdrop-filter:blur(6px);z-index:5}
nav button{background:none;border:0;color:var(--s);font-size:11px;display:flex;flex-direction:column;align-items:center;gap:2px;padding:2px 6px}
nav button b{font-size:18px;line-height:1}nav button.on{color:var(--a)}
.vista{display:none}.vista.on{display:block}canvas{max-width:100%}.cv{position:relative;height:300px}
#act{background:var(--p2);color:var(--t);border:1px solid var(--b);border-radius:10px;padding:7px 12px;font-weight:600}#act:disabled{opacity:.5}
#instalar{display:none;background:var(--a);color:#06101f;border:0;border-radius:10px;padding:7px 12px;font-weight:600}
.leyenda{font-size:12px;color:var(--s);margin-top:8px}
.bot{background:var(--p);border:1px solid var(--b);border-radius:14px;padding:12px;margin-bottom:10px;cursor:pointer}
.bot .cab{display:flex;justify-content:space-between;align-items:flex-start;gap:8px}.bot .nom{font-weight:700;font-size:16px}
.barra{height:8px;border-radius:6px;background:var(--p2);overflow:hidden;margin:4px 0 2px;position:relative}
.barra i{display:block;height:100%;border-radius:6px}.barra .meta{position:absolute;top:-2px;bottom:-2px;width:2px;background:#fff}
.fila3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:8px;margin-top:8px}.fila3 div{font-size:12px;color:var(--s)}.fila3 b{display:block;color:var(--t);font-size:15px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:8px}.kpi{background:var(--p2);border-radius:10px;padding:8px}
.kpi div{font-size:11px;color:var(--s)}.kpi b{font-size:16px}
#modal{display:none;position:fixed;inset:0;background:#000b;z-index:9;overflow:auto;padding:16px}
#modal .in{max-width:900px;margin:auto;background:var(--f);border:1px solid var(--b);border-radius:16px;padding:14px}
#modal .x{float:right;background:var(--p2);color:var(--t);border:0;border-radius:8px;padding:6px 10px}
table.d{width:100%;border-collapse:collapse;font-size:13px}table.d td,table.d th{padding:6px;border-bottom:1px solid var(--b);text-align:left}
.mesnav{display:flex;justify-content:space-between;align-items:center;margin-bottom:8px}.mesnav button{background:var(--p2);color:var(--t);border:1px solid var(--b);border-radius:8px;padding:4px 14px;font-size:18px}.mesnav button:disabled{opacity:.3}
.cal{display:grid;grid-template-columns:repeat(7,1fr) 1.15fr;gap:4px}.cw{font-size:11px;color:var(--s);text-align:center}
.cd{min-width:0;overflow:hidden;white-space:nowrap;min-height:58px;border-radius:8px;background:var(--p2);padding:4px;display:flex;flex-direction:column;align-items:center;justify-content:center;font-size:12px;cursor:default}
.cd[data-d]{cursor:pointer;color:#06101f}.cd .n{font-size:10px;align-self:flex-start;opacity:.75}.cd b{font-size:13px}.cd .o{font-size:10px;opacity:.8}
.cd.vac{background:none}.cd.cs{background:var(--p);border:1px solid var(--b)}
.tira{display:flex;gap:2px}.tira i{width:10px;height:14px;border-radius:2px;display:block}
tr.hb,tr.hm,tr.hd{cursor:pointer}tr.hb.sel td{background:var(--p2)}
@media (max-width:520px){.cd{min-height:50px;padding:2px}.cd b{font-size:11px}.cd .o{display:none}}
</style></head><body>
<header><div><h1>Bots FERCHO</h1><div class="s" id="gen">cargando…</div></div><div style="display:flex;gap:6px"><button id="instalar">Instalar app</button><button id="act">⟳ Actualizar</button></div></header>
<div id="avisoAct" class="s" style="padding:0 16px 8px;line-height:1.6"></div>
<main>
<section class="vista on" id="v-inicio">
 <h2>Cuentas reales</h2><div class="cards" id="c-real"></div>
 <h2>Cuentas demo (pruebas)</h2><div class="cards" id="c-demo"></div>
 <h2>Bots activos por plataforma</h2><div class="cards" id="act-res"></div>
 <div class="chips" id="f-act" style="margin-top:8px"></div><div class="box list" id="act-lista"></div>
 <div class="leyenda">Lo que está puesto en los gráficos de cada terminal, opere o no. <span class="r">Falta</span> = estaba y en el último reporte ya no aparece. <span class="n">Sin registrar</span> = su código no está en el catálogo de bots.</div>
 <h2>Top motores</h2><div class="chips" id="f-top"></div><div class="box"><div class="cv"><canvas id="g-top"></canvas></div>
 <div class="leyenda">Ganancia en dólares de lo ya cerrado. Verde gana, rojo pierde.</div></div>
 <h2>Evolución de cada cuenta (% sobre lo cerrado)</h2><div class="box"><canvas id="g-curvas" height="220"></canvas></div>
</section>
<section class="vista" id="v-real">
 <div class="box" style="margin-top:6px"><b>¿Qué le falta a cada bot para pasar a real?</b>
 <div class="s" id="reglas"></div></div>
 <div class="chips" id="f-amb" style="margin-top:10px"></div>
 <div id="camino" style="margin-top:6px"></div>
</section>
<section class="vista" id="v-ranking">
 <div class="chips" id="f-tipo"></div><div class="chips" id="f-cuenta"></div><div class="chips" id="f-activo"></div>
 <div class="box list" id="lista"></div>
 <h2>¿Qué activo va primero? (por broker)</h2><div class="box"><div class="cv"><canvas id="g-activos"></canvas></div></div>
</section>
<section class="vista" id="v-comparar">
 <h2>La misma entrada: ¿cuánto gana en cada broker?</h2><div class="box"><div class="cv"><canvas id="g-comp"></canvas></div>
 <div class="leyenda" id="comp-ley"></div></div>
 <h2>Últimas entradas compartidas</h2><div class="chips" id="f-comp"></div><div class="box" id="senales"></div>
</section>
<section class="vista" id="v-diario">
 <h2>Diagnóstico de cada día (automático 23:55 Lima)</h2><div class="box" id="cambios"></div>
 <h2>Evolución del PF de cada motor (demo)</h2><div class="box"><canvas id="g-diario" height="240"></canvas></div>
 <div class="box" style="margin-top:10px;overflow-x:auto" id="tabla-diario"></div>
</section>
<section class="vista" id="v-freno">
 <h2>FT-3 v2.2: ¿esto es normal?</h2><div class="s" id="fr-ref" style="margin-bottom:8px"></div><div id="fr-ctas"></div>
 <div class="leyenda" id="fr-ley"></div>
</section>
<section class="vista" id="v-historial">
 <h2>Historial día a día</h2><div class="chips" id="h-amb"></div><div class="chips" id="h-cta"></div>
 <div class="s" id="h-ref" style="margin-bottom:8px"></div><div class="box" id="h-bots" style="overflow-x:auto"></div>
 <div id="h-det"></div>
</section>
</main>
<div id="modal"><div class="in" id="modal-in"></div></div>
<nav><button data-v="inicio" class="on"><b>⌂</b>Inicio</button><button data-v="real"><b>▲</b>A real</button><button data-v="ranking"><b>☰</b>Ranking</button>
<button data-v="comparar"><b>⇄</b>Comparar</button><button data-v="historial"><b>▤</b>Historial</button><button data-v="freno"><b>◉</b>Freno</button><button data-v="diario"><b>▦</b>Diario</button></nav>
<script>
var D, G = {}, fC = '', fA = '', fM = '', fT = 'demo', fTop = 'demo', fAmb = 'demo';
var COL = ['#6aa6ff', '#f0a35d', '#3ecf8e', '#c77dff', '#f05d5e', '#4dd0e1', '#ffd166'];
var $ = function (s) { return document.querySelector(s); };
function f(x, d) { d = d === undefined ? 0 : d; return Number(x || 0).toLocaleString('es-PE', { minimumFractionDigits: d, maximumFractionDigits: d }); }
function sg(x, d) { return (x > 0 ? '+' : '') + f(x, d); }
function cls(x) { return x > 0 ? 'v' : x < 0 ? 'r' : ''; }
function hace(t) { var m = (Date.now() - new Date(t)) / 60000; return m < 60 ? Math.round(m) + ' min' : m < 1440 ? (m / 60).toFixed(1) + ' h' : Math.round(m / 1440) + ' d'; }
function colorCta(id) { var i = D.cuentas.findIndex(function (c) { return c.cuenta === id; }); return COL[(i < 0 ? 0 : i) % COL.length]; }
function nom(id) { return D.nombres[id] || id; }
function nombreBot(r) { return (r.activo ? r.activo + ' · ' : '') + r.bot + (r.motor ? ' ' + r.motor : ''); }
function tagEstado(e) { var c = e === 'candidato a real' ? 'e-candidato' : e === 'en camino' ? 'e-camino' : e === 'vigilar' ? 'e-vigilar' : e === 'no rentable' ? 'e-no' : 'e-prueba';
  return '<span class="tag ' + c + '">' + e + '</span>'; }
function horas(h) { return h === null || h === undefined ? '-' : h < 1 ? Math.round(h * 60) + ' min' : h < 48 ? f(h, 1) + ' h' : f(h / 24, 1) + ' d'; }
Chart.defaults.color = '#8b93a7'; Chart.defaults.borderColor = '#2a3040'; Chart.defaults.font.size = 12;
function alto(id, n) { var e = document.getElementById(id).parentElement; if (e.className === 'cv') e.style.height = Math.max(160, n * 30 + 70) + 'px'; }
function grafico(id, cfg) { if (G[id]) G[id].destroy(); G[id] = new Chart(document.getElementById(id), cfg); }
function barrasH(id, et, val) {
  alto(id, et.length);
  grafico(id, { type: 'bar', data: { labels: et, datasets: [{ data: val, backgroundColor: val.map(function (v) { return v >= 0 ? '#3ecf8e' : '#f05d5e'; }), borderRadius: 6 }] },
    options: { indexAxis: 'y', maintainAspectRatio: false, plugins: { legend: { display: false }, tooltip: { callbacks: { label: function (c) { return sg(c.raw) + ' $'; } } } },
      scales: { y: { ticks: { autoSkip: false } } } } });
}
function chips(id, items, act, fn) {
  $(id).innerHTML = items.map(function (x) { return '<button class="chip' + (x[0] === act ? ' on' : '') + '" data-k="' + x[0] + '">' + x[1] + '</button>'; }).join('');
  $(id).querySelectorAll('button').forEach(function (b) { b.onclick = function () { fn(b.dataset.k); }; });
}
function tarjeta(c) {
  var g = c.ganancia !== null ? c.ganancia : c.cerrado;
  return '<div class="card" style="border-top:3px solid ' + colorCta(c.cuenta) + '"><div><b>' + c.nombre + '</b> <span class="tag' + (c.real ? ' real">REAL' : '">demo') + '</span></div>' +
    '<div class="big">' + f(c.balance) + '</div><div class="s">equidad ' + f(c.equidad) + ' · abierto <span class="' + cls(c.flotante) + '">' + sg(c.flotante) + '</span></div>' +
    '<div class="' + cls(g) + '">' + sg(g) + ' $' + (c.ganancia_pct !== null ? ' (' + sg(c.ganancia_pct, 1) + ' %)' : ' cerrado') + '</div>' +
    '<div class="s">hoy <span class="' + cls(c.hoy) + '">' + sg(c.hoy) + '</span> · hace ' + hace(c.actualizado) + '</div></div>';
}
function inicio() {
  var re = D.cuentas.filter(function (c) { return c.real; }), de = D.cuentas.filter(function (c) { return !c.real; });
  $('#c-real').innerHTML = re.map(tarjeta).join('') || '<div class="s">Sin cuentas reales conectadas.</div>';
  $('#c-demo').innerHTML = de.map(tarjeta).join('') || '<div class="s">Sin cuentas demo.</div>';
  chips('#f-top', [['demo', 'Demo'], ['real', 'Real'], ['', 'Todas']], fTop, function (k) { fTop = k; inicio(); });
  var R = D.ranking.filter(function (r) { return (fTop === '' || (fTop === 'real') === !!r.real) && r.ops > 0; });
  var top = R.slice(0, 10).concat(R.slice(-3).filter(function (r) { return r.neto < 0 && R.indexOf(r) >= 10; }));
  barrasH('g-top', top.map(function (r) { return nombreBot(r) + ' · ' + r.broker; }), top.map(function (r) { return r.neto; }));
  var fe = [...new Set([].concat.apply([], D.cuentas.map(function (c) { return c.curva.map(function (p) { return p[0]; }); })))].sort();
  grafico('g-curvas', { type: 'line', data: { labels: fe.map(function (d) { return d.slice(5); }), datasets: D.cuentas.map(function (c) {
    var m = Object.fromEntries(c.curva), u = null;
    return { label: c.nombre + (c.real ? ' (real)' : ''), data: fe.map(function (d) { if (d in m) u = m[d]; return u; }), borderColor: colorCta(c.cuenta), borderDash: c.real ? [] : [5, 3], tension: .25, pointRadius: 2, spanGaps: true };
  }) }, options: { plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + f(c.raw, 1) + ' %'; } } } }, scales: { y: { ticks: { callback: function (v) { return v + ' %'; } } } } } });
  activos();
}
var fAct = '';
function activos() {
  var A = D.activos || { terminales: [], bots: [] };
  if (!A.terminales.length) { $('#act-res').innerHTML = '<div class="s">Aún sin datos: llegan con el reportero v2.2 al pulsar Actualizar.</div>'; $('#act-lista').innerHTML = ''; $('#f-act').innerHTML = ''; return; }
  $('#act-res').innerHTML = A.terminales.map(function (t) {
    var L = A.bots.filter(function (b) { return b.cuenta === t.cuenta; });
    var on = L.filter(function (b) { return b.estado === 'activo'; }).length, falta = L.length - on;
    var sinReg = L.filter(function (b) { return b.estado === 'activo' && !b.registrado; }).length;
    var c = D.cuentas.find(function (x) { return x.cuenta === t.cuenta; }) || {};
    return '<div class="card"><div class="s"><span style="color:' + colorCta(t.cuenta) + '">●</span> ' + nom(t.cuenta) + (c.real ? ' <span class="tag real">real</span>' : '') + '</div>' +
      '<div class="big">' + on + ' <span class="s">bots activos</span></div>' +
      '<div class="s">' + (t.algo ? '<span class="v">trading algorítmico ON</span>' : '<span class="r">trading algorítmico OFF</span>') + ' · ' + (t.graficos || 0) + ' gráficos</div>' +
      (falta ? '<div class="r" style="font-size:13px">' + falta + ' falta' + (falta > 1 ? 'n' : '') + '</div>' : '') +
      (sinReg ? '<div class="n" style="font-size:13px">' + sinReg + ' sin registrar</div>' : '') +
      '<div class="s">reporte hace ' + hace(t.actualizado) + '</div></div>';
  }).join('');
  chips('#f-act', [['', 'Todas']].concat(A.terminales.map(function (t) { return [t.cuenta, nom(t.cuenta)]; })), fAct, function (k) { fAct = k; activos(); });
  var L = A.bots.filter(function (b) { return !fAct || b.cuenta === fAct; });
  L.sort(function (a, b) { return (a.estado === 'falta' ? 0 : 1) - (b.estado === 'falta' ? 0 : 1) || (a.codigo || 'zz').localeCompare(b.codigo || 'zz') || a.simbolo.localeCompare(b.simbolo); });
  $('#act-lista').innerHTML = L.map(function (b) {
    var est = b.estado === 'falta' ? '<span class="tag e-no">falta</span>' : !b.registrado ? '<span class="tag e-vigilar">sin registrar</span>' : '<span class="tag e-camino">activo</span>';
    return '<div class="it"><div><div class="t1">' + (b.codigo || '¿?') + (b.version ? ' <span class="s">v' + b.version + '</span>' : '') + ' · ' + b.simbolo + ' ' + b.tf + '</div>' +
      '<div class="t2">' + nom(b.cuenta) + ' · ' + b.ea + (b.estado === 'falta' ? ' · visto hace ' + hace(b.visto) : ' · desde ' + b.desde.slice(0, 10)) + '</div></div>' +
      '<div class="val">' + est + '</div></div>';
  }).join('') || '<div class="s">Sin bots en los gráficos.</div>';
}
function barra(valor, meta, max, color) {
  var p = Math.max(0, Math.min(100, valor / max * 100)), mp = Math.min(100, meta / max * 100);
  return '<div class="barra"><i style="width:' + p + '%;background:' + color + '"></i>' + (meta !== null ? '<span class="meta" style="left:' + mp + '%"></span>' : '') + '</div>';
}
function camino() {
  var R = D.reglas;
  $('#reglas').innerHTML = 'Para pasar a real un motor necesita, sumando sus cuentas demo: <b>PF ≥ ' + f(R.pf_min, 2) + '</b>, ganancia positiva, la 2.ª mitad de sus operaciones sin perder (PF ≥ 1) y un mínimo de operaciones según su velocidad: ' +
    '<b>rápido</b> (5+ por semana) ' + R.min_ops.rapido + ', <b>medio</b> ' + R.min_ops.medio + ', <b>lento</b> ' + R.min_ops.lento + '. La raya blanca en cada barra es la meta. Toca un bot para ver su informe completo.';
  chips('#f-amb', [['demo', 'En pruebas (demo)'], ['real', 'Ya en real']], fAmb, function (k) { fAmb = k; camino(); });
  var L = D.camino[fAmb] || [];
  $('#camino').innerHTML = L.map(function (c, i) {
    var accCol = c.acierto_nec !== null && c.acierto >= c.acierto_nec ? 'var(--v)' : 'var(--n)';
    return '<div class="bot" data-i="' + i + '"><div class="cab"><div><div class="nom">' + nombreBot(c) + '</div><div class="s">' + c.velocidad + ' · ' + f(c.ops_semana, 1) + ' ops/semana · ' +
      c.cuentas.map(function (x) { return x.broker; }).join(', ') + '</div></div><div style="text-align:right">' + tagEstado(c.estado) +
      '<div class="' + cls(c.neto) + '" style="font-weight:700;margin-top:4px">' + sg(c.neto) + ' $</div></div></div>' +
      '<div class="s" style="margin-top:8px">Operaciones ' + c.ops + ' / ' + c.min_ops + (c.faltan ? ' · faltan <b style="color:var(--t)">' + c.faltan + '</b>' + (c.eta ? ' (≈ ' + c.eta + ')' : '') : ' · completas') + '</div>' +
      barra(c.ops, c.min_ops, c.min_ops, 'var(--a)') +
      '<div class="s">Factor de beneficio ' + f(c.pf, 2) + ' / meta ' + f(c.pf_min, 2) + '</div>' + barra(Math.min(c.pf, 3), c.pf_min, 3, c.pf >= c.pf_min ? 'var(--v)' : c.pf >= 1 ? 'var(--n)' : 'var(--r)') +
      '<div class="s">Acierto ' + f(c.acierto) + ' % · necesario ' + (c.acierto_nec === null ? '-' : f(c.acierto_nec) + ' %') + ' (gana ' + f(c.payoff, 2) + ' veces lo que pierde)</div>' +
      barra(c.acierto, c.acierto_nec, 100, accCol) +
      '<div class="fila3"><div>Perdidas seguidas<b>' + c.racha + ' <span class="s">(máx ' + c.racha_max + ')</span></b></div><div>Caída máx.<b class="r">' + f(c.caida) + ' $</b></div>' +
      '<div>Progreso<b>' + c.progreso + ' %</b></div></div></div>';
  }).join('') || '<div class="s">Aún no hay operaciones.</div>';
  document.querySelectorAll('#camino .bot').forEach(function (el) { el.onclick = function () { informe(L[+el.dataset.i], fAmb); }; });
}
function informe(c, amb) {
  var h = '<button class="x" onclick="document.getElementById(\\'modal\\').style.display=\\'none\\'">Cerrar</button>' +
    '<h1 style="margin:0 0 2px">' + nombreBot(c) + '</h1><div class="s">' + (amb === 'real' ? 'cuentas reales' : 'suma de cuentas demo') + ' · desde ' + (c.desde || '-').slice(0, 10) + ' · ' + tagEstado(c.estado) + '</div>' +
    '<h2>Resumen</h2><div class="kpis">' +
    [['Ganancia neta', sg(c.neto, 2) + ' $', cls(c.neto)], ['Factor de beneficio', f(c.pf, 2), ''], ['Sharpe (por operación)', c.sharpe === null ? '-' : f(c.sharpe, 2), ''],
     ['Factor de recuperación', c.recuperacion === null ? '-' : f(c.recuperacion, 2), ''], ['Caída máxima', f(c.caida, 2) + ' $', 'r'], ['Operaciones', c.ops + ' (' + f(c.ops_semana, 1) + '/sem)', ''],
     ['Acierto', f(c.acierto, 1) + ' %', ''], ['Acierto necesario', c.acierto_nec === null ? '-' : f(c.acierto_nec, 1) + ' %', ''], ['Tiempo medio abierto', horas(c.horas_media), ''],
     ['Ganancia media', f(c.gan_media, 2) + ' $', 'v'], ['Pérdida media', f(c.perd_media, 2) + ' $', 'r'], ['Mejor / peor', sg(c.mejor) + ' / ' + f(c.peor), ''],
     ['Ganadoras seguidas máx', c.gan_seg_max, ''], ['Perdedoras seguidas máx', c.racha_max, ''], ['PF 2.ª mitad', f(c.pf_2a_mitad, 2), ''],
     ['Compras', c.compras + ' · ' + sg(c.neto_compras) + ' $', cls(c.neto_compras)], ['Ventas', c.ventas + ' · ' + sg(c.neto_ventas) + ' $', cls(c.neto_ventas)], ['Abiertas ahora', c.abiertas + ' · ' + sg(c.flotante) + ' $', cls(c.flotante)]
    ].map(function (k) { return '<div class="kpi"><div>' + k[0] + '</div><b class="' + k[2] + '">' + k[1] + '</b></div>'; }).join('') + '</div>' +
    '<h2>Curva de ganancias (operación a operación)</h2><div class="box"><canvas id="g-inf" height="200"></canvas></div>' +
    '<h2>Proyección</h2><div class="box s">' + (c.faltan ? 'Al ritmo actual (' + f(c.ops_semana, 1) + ' operaciones por semana) completa las ' + c.min_ops + ' operaciones hacia el <b style="color:var(--t)">' + (c.eta || '-') + '</b>. ' : 'Ya tiene las operaciones mínimas. ') +
    'Con su pago medio (' + f(c.payoff, 2) + ' a 1) necesita acertar ' + (c.acierto_nec === null ? '-' : f(c.acierto_nec, 1) + ' %') + ' para un PF de ' + f(c.pf_min, 2) + '; hoy acierta ' + f(c.acierto, 1) + ' %. ' +
    'Si mantiene su ganancia media por operación (' + sg(c.ops ? c.neto / c.ops : 0, 2) + ' $), en las próximas 100 operaciones sumaría ≈ ' + sg(c.ops ? c.neto / c.ops * 100 : 0) + ' $.</div>' +
    '<h2>Por cuenta</h2><div class="box"><table class="d"><tr><th>Cuenta</th><th>Ops</th><th>Neto $</th></tr>' +
    c.cuentas.map(function (x) { return '<tr><td><span style="color:' + colorCta(x.cuenta) + '">●</span> ' + x.broker + '</td><td>' + x.ops + '</td><td class="' + cls(x.neto) + '">' + sg(x.neto, 2) + '</td></tr>'; }).join('') + '</table></div>';
  $('#modal-in').innerHTML = h; $('#modal').style.display = 'block';
  grafico('g-inf', { type: 'line', data: { labels: c.curva.map(function (v, i) { return i + 1; }), datasets: [{ data: c.curva, borderColor: '#6aa6ff', fill: true, backgroundColor: '#6aa6ff22', pointRadius: 0, tension: .2 }] },
    options: { plugins: { legend: { display: false } } } });
}
function ranking() {
  chips('#f-tipo', [['demo', 'Demo'], ['real', 'Real'], ['', 'Todas']], fT, function (k) { fT = k; fC = ''; ranking(); });
  var cts = D.cuentas.filter(function (c) { return fT === '' || (fT === 'real') === !!c.real; });
  chips('#f-cuenta', [['', 'Todas las cuentas']].concat(cts.map(function (c) { return [c.cuenta, c.nombre]; })), fC, function (k) { fC = k; ranking(); });
  var base = D.ranking.filter(function (r) { return (fT === '' || (fT === 'real') === !!r.real) && (!fC || r.cuenta === fC); });
  var act = [...new Set(base.map(function (r) { return r.activo; }))];
  chips('#f-activo', [['', 'Todos los activos']].concat(act.map(function (a) { return [a, a]; })), fA, function (k) { fA = k; ranking(); });
  var L = base.filter(function (r) { return !fA || r.activo === fA; });
  $('#lista').innerHTML = L.map(function (r, i) {
    return '<div class="it"><div style="display:flex;align-items:center"><span class="pos">' + (i + 1) + '</span><div><div class="t1">' + nombreBot(r) + '</div>' +
      '<div class="t2"><span style="color:' + colorCta(r.cuenta) + '">●</span> ' + r.broker + (r.real ? ' (real)' : '') + ' · ' + r.ops + '/' + r.min_ops + ' ops · acierto ' + f(r.acierto) + ' % (nec. ' + (r.acierto_nec === null ? '-' : f(r.acierto_nec)) + ' %) · PF ' + f(r.pf, 2) +
      ' · perd. seguidas ' + r.racha + ' (máx ' + r.racha_max + ')' + (r.abiertas ? ' · abierta ' + sg(r.flotante) : '') + '</div></div></div>' +
      '<div class="val ' + cls(r.neto) + '">' + sg(r.neto) + ' $<div>' + tagEstado(r.estado) + '</div></div></div>';
  }).join('') || '<div class="s">Sin datos</div>';
  var o = [...new Set(base.map(function (r) { return r.activo; }))].map(function (a) { return [a, base.filter(function (r) { return r.activo === a; }).reduce(function (s, r) { return s + r.neto; }, 0)]; })
    .sort(function (x, y) { return y[1] - x[1]; }).map(function (x) { return x[0]; });
  alto('g-activos', o.length * cts.length * 0.7);
  grafico('g-activos', { type: 'bar', data: { labels: o, datasets: cts.map(function (c) {
    return { label: c.nombre, backgroundColor: colorCta(c.cuenta), borderRadius: 4, data: o.map(function (a) { return base.filter(function (r) { return r.activo === a && r.cuenta === c.cuenta; }).reduce(function (s, r) { return s + r.neto; }, 0); }) };
  }) }, options: { indexAxis: 'y', maintainAspectRatio: false } });
}
function comparar() {
  var C = D.comparar.filter(function (c) { return Object.keys(c.comun).length >= 2; }).sort(function (a, b) { return b.en_todas - a.en_todas; });
  var ctas = D.cuentas.map(function (c) { return c.cuenta; });
  alto('g-comp', C.length * ctas.length * 0.7);
  grafico('g-comp', { type: 'bar', data: { labels: C.map(nombreBot), datasets: ctas.map(function (id) {
    return { label: nom(id), backgroundColor: colorCta(id), borderRadius: 4, data: C.map(function (c) { return c.comun[id] === undefined ? null : c.comun[id]; }) };
  }) }, options: { indexAxis: 'y', maintainAspectRatio: false, plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + sg(c.raw) + ' $'; } } } } } });
  $('#comp-ley').innerHTML = 'Barras = suma en dólares SOLO de las entradas que abrieron en todos sus brokers. La hora de cada servidor se ajusta sola (horas en hora de ' + D.referencia_hora + ').' +
    C.map(function (c) { return '<br><b>' + nombreBot(c) + '</b>: ' + c.en_todas + ' de ' + c.senales + ' señales en todos (' + f(c.senales ? c.en_todas / c.senales * 100 : 0) + ' %)'; }).join('');
  var mot = [...new Set(D.senales.map(nombreBot))];
  chips('#f-comp', [['', 'Todos']].concat(mot.map(function (m) { return [m, m]; })), fM, function (k) { fM = k; comparar(); });
  $('#senales').innerHTML = D.senales.filter(function (s) { return !fM || nombreBot(s) === fM; }).map(function (s) {
    return '<div class="sig"><div><b>' + nombreBot(s) + '</b> <span class="s">' + s.lado + '</span></div><div class="s">' + s.fecha + '</div>' +
      '<div class="res" style="grid-column:1/3">' + Object.keys(s.res).map(function (id) { var v = s.res[id];
        return '<span><span style="color:' + colorCta(id) + '">●</span> ' + nom(id) + ' <b class="' + cls(v) + '">' + (v === null ? 'abierta' : sg(v)) + '</b></span>'; }).join('') + '</div></div>';
  }).join('') || '<div class="s">Aún no hay entradas compartidas.</div>';
}
function diario() {
  var R = (D.diario || []).filter(function (x) { return x.ambito === 'demo'; });
  var nombres = {}; (D.camino.demo || []).concat(D.camino.real || []).forEach(function (c) { nombres[c.magic] = nombreBot(c); });
  var fechas = [...new Set(R.map(function (x) { return x.fecha; }))].sort();
  var porM = {}; R.forEach(function (x) { (porM[x.magic] = porM[x.magic] || {})[x.fecha] = x; });
  var cambios = [];
  Object.keys(porM).forEach(function (m) { var ant = null; fechas.forEach(function (fe) { var x = porM[m][fe]; if (!x) return;
    if (ant && ant.estado !== x.estado) cambios.push([fe, nombres[m] || m, ant.estado, x.estado]); ant = x; }); });
  $('#cambios').innerHTML = fechas.length ? ('<div class="s">Última foto: ' + fechas[fechas.length - 1] + ' · ' + Object.keys(porM).length + ' motores</div>' +
    (cambios.length ? cambios.reverse().slice(0, 30).map(function (c) { return '<div style="padding:6px 0;border-bottom:1px solid var(--b)"><span class="s">' + c[0] + '</span> <b>' + c[1] + '</b>: ' + tagEstado(c[2]) + ' → ' + tagEstado(c[3]) + '</div>'; }).join('')
      : '<div class="s" style="margin-top:6px">Sin cambios de estado todavía.</div>'))
    : '<div class="s">La primera foto se guarda hoy a las 23:55 (hora de Lima). Desde ahí verás aquí cada día cómo va cada bot y cuándo cambia de estado.</div>';
  var top = (D.camino.demo || []).slice(0, 8).map(function (c) { return c.magic; });
  grafico('g-diario', { type: 'line', data: { labels: fechas.map(function (d) { return d.slice(5); }), datasets: top.map(function (m, i) {
    return { label: nombres[m], data: fechas.map(function (fe) { return porM[m] && porM[m][fe] ? Math.min(porM[m][fe].pf, 4) : null; }), borderColor: COL[i % COL.length], tension: .2, pointRadius: 2, spanGaps: true };
  }) }, options: { scales: { y: { min: 0, max: 4 } } } });
  var ult = fechas[fechas.length - 1];
  $('#tabla-diario').innerHTML = ult ? '<table class="d"><tr><th>Motor</th><th>Ops</th><th>Faltan</th><th>PF</th><th>Acierto</th><th>Neto $</th><th>Estado</th></tr>' +
    Object.keys(porM).filter(function (m) { return porM[m][ult]; }).map(function (m) { var x = porM[m][ult];
      return '<tr><td>' + (nombres[m] || m) + '</td><td>' + x.ops + '</td><td>' + x.faltan + '</td><td>' + f(x.pf, 2) + '</td><td>' + f(x.acierto) + ' %</td><td class="' + cls(x.neto) + '">' + sg(x.neto) + '</td><td>' + tagEstado(x.estado) + '</td></tr>'; }).join('') + '</table>' : '';
}
// --- v3.5 freno: reporte diario de la FT-3 v2.2 por cuenta ---
var SAL = null;
function freno() {
  if (!SAL) { $('#fr-ctas').innerHTML = '<div class="s">cargando…</div>'; fetch('/api/salud').then(function (r) { return r.json(); }).then(function (d) { SAL = d; freno(); }); return; }
  var E = SAL.esperado;
  $('#fr-ref').textContent = 'Comparado con la simulación 2017-2026 de la v2.2 con costos. La mitad de los días la cuenta está a ' + f(E.caida_pct['50']) + ' USD o más de su pico; solo 1 de cada 20 días pasa de ' + f(E.caida_pct['95']) + ' USD.';
  $('#fr-ctas').innerHTML = SAL.cuentas.map(function (c, i) {
    var col = c.lectura === 'fuera de lo normal' ? 'r' : c.lectura === 'alta pero esperable' ? 'n' : 'v';
    var mot = ['E1', 'E2', 'E3'].filter(function (m) { return c.motores[m]; }).map(function (m) { var x = c.motores[m];
      return '<tr><td>' + m + '</td><td class="' + cls(x.dia) + '">' + sg(x.dia, 2) + '</td><td class="' + cls(x.semana) + '">' + sg(x.semana, 2) + '</td><td class="' + cls(x.total) + '">' + sg(x.total, 2) + '</td><td>' + x.ops + '</td></tr>'; }).join('');
    var dp = c.dias_con_ops_30 >= 5 ? f(c.dias_pos_30) + ' %' : 'pocos días';
    return '<div class="bot" style="cursor:default"><div class="cab"><div><div class="nom">' + c.broker + (c.real ? ' <span class="tag real">real</span>' : ' <span class="tag">demo</span>') + '</div>' +
      '<div class="s">Desde ' + c.config.desde + (c.config.configurada ? '' : ' (por defecto)') + (c.config.solo ? ' · saldo propio del bot' : ' · saldo de la cuenta') + '</div></div>' +
      '<div style="text-align:right"><b class="' + col + '">' + c.lectura + '</b><div class="s">' + (c.caida > 0 ? 'percentil ' + f(c.percentil_caida) : '') + '</div></div></div>' +
      '<div class="kpis" style="margin-top:8px">' +
      '<div class="kpi"><div>Caída desde el pico</div><b class="' + (c.caida > 0 ? 'r' : '') + '">' + f(c.caida) + ' USD</b><div>' + (c.veces_por_anio ? 'pasa ~' + f(c.veces_por_anio, 1) + ' veces al año' : '') + '</div></div>' +
      '<div class="kpi"><div>Freno</div><b>' + f(c.factor * 100) + ' %</b><div>riesgo por operación ' + f(c.riesgo) + ' USD</div></div>' +
      '<div class="kpi"><div>Margen hasta el piso</div><b>' + f(c.margen_piso) + ' USD</b><div>saldo ' + f(c.saldo) + '</div></div>' +
      '<div class="kpi"><div>R hoy · semana · total</div><b>' + sg(c.R.dia, 2) + ' · ' + sg(c.R.semana, 2) + ' · ' + sg(c.R.total, 2) + '</b><div>1 R = 100 USD</div></div>' +
      '<div class="kpi"><div>Días positivos (30 días)</div><b>' + dp + '</b><div>lo normal ' + f(c.esperado_dias_pos.p50_30d) + ' % (' + f(c.esperado_dias_pos.p10_30d) + '-' + f(c.esperado_dias_pos.p90_30d) + ')</div></div>' +
      '<div class="kpi"><div>Quedar a 150 USD del piso</div><b>' + f(c.prob_sin_margen.d30) + ' %</b><div>en 30 días · ' + f(c.prob_sin_margen.d90) + ' % en 90 · ' + f(c.prob_sin_margen.d365) + ' % en un año</div></div></div>' +
      (mot ? '<table class="d" style="margin-top:8px"><tr><th>Motor</th><th>Hoy R</th><th>Semana R</th><th>Total R</th><th>Ops</th></tr>' + mot + '</table>' : '') +
      (c.abiertas ? '<div class="s" style="margin-top:6px">' + c.abiertas + ' abiertas, flotante ' + sg(c.flotante, 2) + ' USD</div>' : '') +
      (c.alertas.length ? '<div style="margin-top:8px">' + c.alertas.map(function (a) { return '<div class="r">⚠ ' + a + '</div>'; }).join('') + '</div>' : '') +
      (c.curva.length > 1 ? '<div class="cv" style="height:160px;margin-top:8px"><canvas id="fr-g' + i + '"></canvas></div>' : '') + '</div>';
  }).join('') || '<div class="s">Ninguna cuenta tiene operaciones de la FT-3 todavía.</div>';
  SAL.cuentas.forEach(function (c, i) { if (c.curva.length > 1) grafico('fr-g' + i, { type: 'line', data: { labels: c.curva.map(function (u) { return u.dia.slice(5); }),
    datasets: [{ label: 'saldo', data: c.curva.map(function (u) { return u.saldo; }), borderColor: COL[0], pointRadius: 2, tension: .2 },
      { label: 'pico', data: c.curva.map(function (u) { return u.pico; }), borderColor: '#8b93a7', borderDash: [4, 4], pointRadius: 0 }] }, options: { maintainAspectRatio: false, plugins: { legend: { display: false } } } }); });
  $('#fr-ley').innerHTML = 'Freno: riesgo 100 % mientras la caída desde el pico es menor a 100 USD, 50 % hasta 200 y 25 % desde 200; vuelve al 100 % solo con un pico nuevo. ' +
    'Riesgo por operación = el menor entre 100 USD × freno y (saldo − piso) ÷ 6. El pico se mide desde la fecha de instalación de la v2.2 en cada cuenta.';
}
// --- v3.4 historial: calendario y bitacora dia a dia por bot y por motor ---
var H = null, hAmb = 'demo', hCta = '', hBot = '', hMot = '', hMes = '';
var MESES = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto', 'septiembre', 'octubre', 'noviembre', 'diciembre'];
function historial() {
  if (!H) { $('#h-bots').innerHTML = '<div class="s">Cargando historial…</div>';
    fetch('/api/historial').then(function (r) { return r.json(); }).then(function (d) { H = d; prepH(); historial(); }); return; }
  var cts = H.cuentas.filter(function (c) { return hAmb === '' || (hAmb === 'real') === !!c.real; });
  if (hCta && !cts.some(function (c) { return c.cuenta === hCta; })) hCta = '';
  chips('#h-amb', [['demo', 'Demo'], ['real', 'Real'], ['', 'Todas']], hAmb, function (k) { hAmb = k; historial(); });
  chips('#h-cta', [['', 'Todas las cuentas']].concat(cts.map(function (c) { return [c.cuenta, c.nombre + (c.real ? ' (real)' : '')]; })), hCta, function (k) { hCta = k; historial(); });
  var O = opsH(null, null);
  var bots = H.bots.filter(function (b) { return O.some(function (o) { return o.bot === b.codigo; }); });
  if (!bots.some(function (b) { return b.codigo === hBot; })) { hBot = bots.length ? bots[0].codigo : ''; hMot = ''; hMes = ''; }
  $('#h-ref').textContent = 'Cada operación cuenta el día en que cerró, en la hora del servidor de ' + (H.referencia_hora || '—') + '. Toca un bot para ver su calendario; toca un día para ver sus operaciones.';
  var mesAct = (O.length ? O[O.length - 1].dia : new Date().toISOString()).slice(0, 7);
  $('#h-bots').innerHTML = bots.length ? '<table class="d"><tr><th>Bot</th><th>Días</th><th>Verdes</th><th>Este mes $</th><th>Total $</th><th>Últimos 10 días</th></tr>' +
    bots.map(function (b) { var L = O.filter(function (o) { return o.bot === b.codigo; }), D1 = porDia(L), dias = Object.keys(D1).sort();
      var ver = dias.filter(function (d) { return D1[d].neto > 0; }).length, mes = L.filter(function (o) { return o.dia.slice(0, 7) === mesAct; }).reduce(function (a, o) { return a + o.neto; }, 0);
      var tot = L.reduce(function (a, o) { return a + o.neto; }, 0);
      return '<tr class="hb' + (b.codigo === hBot ? ' sel' : '') + '" data-b="' + b.codigo + '"><td><b>' + b.codigo + '</b> <span class="s">' + b.activo + '</span>' + (b.instalado ? '' : ' <span class="tag">retirado</span>') + '</td>' +
        '<td>' + dias.length + '</td><td>' + (dias.length ? f(ver / dias.length * 100) + ' %' : '-') + '</td><td class="' + cls(mes) + '">' + sg(mes) + '</td><td class="' + cls(tot) + '"><b>' + sg(tot) + '</b></td>' +
        '<td><div class="tira">' + dias.slice(-10).map(function (d) { return '<i title="' + d + ': ' + sg(D1[d].neto) + ' $" style="background:' + colorDia(D1[d].neto, 0) + '"></i>'; }).join('') + '</div></td></tr>';
    }).join('') + '</table>' : '<div class="s">Sin operaciones cerradas con este filtro.</div>';
  document.querySelectorAll('#h-bots tr.hb').forEach(function (el) { el.onclick = function () { hBot = el.dataset.b; hMot = ''; hMes = ''; historial(); }; });
  detalleBot();
}
function prepH() {
  var porBot = {};
  Object.keys(H.motores).forEach(function (m) { var x = H.motores[m]; (porBot[x[0]] = porBot[x[0]] || []).push(+m); });
  H.bots = Object.keys(porBot).map(function (k) {
    var ms_ = porBot[k].sort(), act = [...new Set(ms_.map(function (m) { return H.motores[m][2]; }))], nom_ = {};
    var unicos = new Set(ms_.map(function (m) { return H.motores[m][1]; })).size === ms_.length;
    ms_.forEach(function (m) { var x = H.motores[m]; nom_[m] = unicos ? (x[1] || 'único') : (x[2] || x[1] || String(m)); });
    return { codigo: k, magics: ms_, activo: act.length === 1 ? act[0] : act.join(', '), nombres: nom_, instalado: !!(H.instalados || {})[k] };
  }).sort(function (a, b) { return (b.instalado - a.instalado) || a.codigo.localeCompare(b.codigo); });
  H.O = H.ops.map(function (o) { var m = H.motores[o[1]], c = H.cuentas[o[0]];
    return { cuenta: c.cuenta, real: c.real, magic: o[1], bot: m[0], dia: o[2], t0: o[3], t1: o[4], lado: o[5], neto: o[6], vol: o[7], simbolo: o[8] }; });
}
function opsH(bot, magic) {
  return H.O.filter(function (o) { return (hAmb === '' || (hAmb === 'real') === !!o.real) && (!hCta || o.cuenta === hCta) && (!bot || o.bot === bot) && (!magic || o.magic === magic); });
}
function porDia(L) { var D2 = {}; L.forEach(function (o) { var x = D2[o.dia] = D2[o.dia] || { neto: 0, ops: 0, gan: 0, mot: {}, L: [] };
  x.neto += o.neto; x.ops++; if (o.neto > 0) x.gan++; x.mot[o.magic] = (x.mot[o.magic] || 0) + o.neto; x.L.push(o); }); return D2; }
function colorDia(v, ref) { if (!v) return 'var(--p2)'; var a = ref ? Math.max(.25, Math.min(1, Math.abs(v) / ref)) : 1;
  return v > 0 ? 'rgba(62,207,142,' + a + ')' : 'rgba(240,93,94,' + a + ')'; }
function botSel() { return H.bots.find(function (b) { return b.codigo === hBot; }); }
function detalleBot() {
  var b = botSel(); if (!b) { $('#h-det').innerHTML = ''; return; }
  var L = opsH(b.codigo, hMot ? +hMot : null), D2 = porDia(L), dias = Object.keys(D2).sort();
  var mags = b.magics.filter(function (m) { return opsH(b.codigo, m).length; });
  var titulo = b.codigo + ' · ' + b.activo + (hMot ? ' · motor ' + b.nombres[hMot] : '');
  var h = '<h2>' + titulo + '</h2><div class="chips" id="h-mot"></div>';
  // kpis por dia
  var netos = dias.map(function (d) { return D2[d].neto; }), tot = netos.reduce(function (a, x) { return a + x; }, 0);
  var ver = netos.filter(function (x) { return x > 0; }).length, roj = netos.filter(function (x) { return x < 0; }).length;
  var mej = dias.length ? dias.reduce(function (a, d) { return D2[d].neto > D2[a].neto ? d : a; }) : null, peo = dias.length ? dias.reduce(function (a, d) { return D2[d].neto < D2[a].neto ? d : a; }) : null;
  var rac = 0, racM = 0, rv = 0, rvM = 0, acc = 0, pico = 0, cai = 0; netos.forEach(function (x) { if (x < 0) { rac++; racM = Math.max(racM, rac); rv = 0; } else { rac = 0; if (x > 0) { rv++; rvM = Math.max(rvM, rv); } }
    acc += x; pico = Math.max(pico, acc); cai = Math.min(cai, acc - pico); });
  h += '<div class="kpis">' + [['Neto', sg(tot, 2) + ' $', cls(tot)], ['Días con operaciones', dias.length + ' · ' + L.length + ' ops', ''],
    ['Días verdes / rojos', ver + ' / ' + roj + (dias.length ? ' (' + f(ver / dias.length * 100) + ' %)' : ''), ''], ['Promedio por día', sg(dias.length ? tot / dias.length : 0, 2) + ' $', cls(tot)],
    ['Mejor día', mej ? sg(D2[mej].neto) + ' $ · ' + mej.slice(5) : '-', 'v'], ['Peor día', peo ? sg(D2[peo].neto) + ' $ · ' + peo.slice(5) : '-', 'r'],
    ['Días rojos seguidos', rac + ' (máx ' + racM + ')', rac ? 'r' : ''], ['Días verdes seguidos máx', rvM, ''], ['Caída máx. (por días)', f(cai, 2) + ' $', 'r']
  ].map(function (k) { return '<div class="kpi"><div>' + k[0] + '</div><b class="' + k[2] + '">' + k[1] + '</b></div>'; }).join('') + '</div>';
  // detalle por motor (solo en la vista del bot completo)
  if (!hMot && mags.length > 1) {
    h += '<h2>Cada motor día a día</h2><div class="box" style="overflow-x:auto"><table class="d"><tr><th>Motor</th><th>Días</th><th>Verdes</th><th>Ops</th><th>Mejor día</th><th>Peor día</th><th>Neto $</th></tr>' +
      mags.map(function (m) { var Lm = opsH(b.codigo, m), Dm = porDia(Lm), dm = Object.keys(Dm), vm = dm.filter(function (d) { return Dm[d].neto > 0; }).length;
        var nm = Lm.reduce(function (a, o) { return a + o.neto; }, 0), xs = dm.map(function (d) { return Dm[d].neto; });
        return '<tr class="hm" data-m="' + m + '"><td><b>' + b.nombres[m] + '</b></td><td>' + dm.length + '</td><td>' + (dm.length ? f(vm / dm.length * 100) + ' %' : '-') + '</td><td>' + Lm.length + '</td>' +
          '<td class="v">' + sg(Math.max.apply(null, xs)) + '</td><td class="r">' + sg(Math.min.apply(null, xs)) + '</td><td class="' + cls(nm) + '"><b>' + sg(nm, 2) + '</b></td></tr>';
      }).join('') + '</table><div class="leyenda">Toca un motor para ver su propio calendario y bitácora.</div></div>';
  }
  // calendario del mes
  var meses = [...new Set(dias.map(function (d) { return d.slice(0, 7); }))];
  if (!hMes || meses.indexOf(hMes) < 0) hMes = meses.length ? meses[meses.length - 1] : new Date().toISOString().slice(0, 7);
  var im = meses.indexOf(hMes);
  h += '<h2>Calendario</h2><div class="box"><div class="mesnav"><button id="m-ant"' + (im > 0 ? '' : ' disabled') + '>‹</button><b>' + MESES[+hMes.slice(5) - 1] + ' ' + hMes.slice(0, 4) + '</b><button id="m-sig"' + (im < meses.length - 1 ? '' : ' disabled') + '>›</button></div>' +
    calendario(hMes, D2, b) + '<div class="leyenda">Verde gana, rojo pierde; cuanto más intenso, más grande el día. La última columna suma la semana.</div></div>';
  // grafico diario
  h += '<h2>Resultado de cada día y acumulado</h2><div class="box"><canvas id="g-hdia" height="200"></canvas></div>';
  // bitacora
  h += '<h2>Bitácora</h2><div class="box" style="overflow-x:auto"><table class="d"><tr><th>Día</th><th>Ops</th><th>G / P</th>' +
    (!hMot && mags.length > 1 ? mags.map(function (m) { return '<th>' + b.nombres[m] + '</th>'; }).join('') : '') + '<th>Neto $</th><th>Acumulado $</th></tr>';
  var ac = 0, filas = dias.map(function (d) { ac += D2[d].neto; return [d, ac]; }).reverse();
  h += filas.map(function (x) { var d = x[0], y = D2[d];
    return '<tr class="hd" data-d="' + d + '"><td>' + diaTxt(d) + '</td><td>' + y.ops + '</td><td>' + y.gan + ' / ' + (y.ops - y.gan) + '</td>' +
      (!hMot && mags.length > 1 ? mags.map(function (m) { var v = y.mot[m]; return '<td class="' + cls(v) + '">' + (v === undefined ? '<span class="s">·</span>' : sg(v)) + '</td>'; }).join('') : '') +
      '<td class="' + cls(y.neto) + '"><b>' + sg(y.neto, 2) + '</b></td><td class="' + cls(x[1]) + '">' + sg(x[1]) + '</td></tr>'; }).join('') + '</table></div>';
  $('#h-det').innerHTML = h;
  chips('#h-mot', [['', 'Todo el bot']].concat(mags.map(function (m) { return [String(m), b.nombres[m]]; })), hMot, function (k) { hMot = k; hMes = ''; detalleBot(); });
  document.querySelectorAll('#h-det tr.hm').forEach(function (el) { el.onclick = function () { hMot = el.dataset.m; hMes = ''; detalleBot(); window.scrollTo(0, $('#h-det').offsetTop - 10); }; });
  document.querySelectorAll('#h-det [data-d]').forEach(function (el) { el.onclick = function () { verDia(el.dataset.d, D2[el.dataset.d], b); }; });
  if ($('#m-ant')) $('#m-ant').onclick = function () { hMes = meses[im - 1]; detalleBot(); };
  if ($('#m-sig')) $('#m-sig').onclick = function () { hMes = meses[im + 1]; detalleBot(); };
  var a2 = 0;
  grafico('g-hdia', { data: { labels: dias.map(function (d) { return d.slice(5); }), datasets: [
    { type: 'bar', label: 'Día', data: netos.map(function (x) { return Math.round(x * 100) / 100; }), backgroundColor: netos.map(function (x) { return x >= 0 ? '#3ecf8e' : '#f05d5e'; }), borderRadius: 3, order: 2 },
    { type: 'line', label: 'Acumulado', data: netos.map(function (x) { a2 += x; return Math.round(a2 * 100) / 100; }), borderColor: '#6aa6ff', pointRadius: 0, tension: .2, order: 1 }] },
    options: { plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + sg(c.raw, 2) + ' $'; } } } } } });
}
function diaTxt(d) { var w = ['dom', 'lun', 'mar', 'mié', 'jue', 'vie', 'sáb'][new Date(d + 'T12:00:00Z').getUTCDay()]; return w + ' ' + d.slice(8) + '/' + d.slice(5, 7); }
function calendario(mes, D2, b) {
  var y = +mes.slice(0, 4), m = +mes.slice(5) - 1, n = new Date(Date.UTC(y, m + 1, 0)).getUTCDate(), ini = (new Date(Date.UTC(y, m, 1)).getUTCDay() + 6) % 7;
  var ref = 0; Object.keys(D2).forEach(function (d) { if (d.slice(0, 7) === mes) ref = Math.max(ref, Math.abs(D2[d].neto)); });
  var h = '<div class="cal"><div class="cw">lun</div><div class="cw">mar</div><div class="cw">mié</div><div class="cw">jue</div><div class="cw">vie</div><div class="cw">sáb</div><div class="cw">dom</div><div class="cw">semana</div>';
  var sem = 0, ops = 0;
  for (var i = 0; i < ini; i++) h += '<div class="cd vac"></div>';
  for (var d = 1; d <= n; d++) {
    var k = mes + '-' + ('0' + d).slice(-2), x = D2[k];
    if (x) { sem += x.neto; ops += x.ops; }
    h += x ? '<div class="cd" data-d="' + k + '" style="background:' + colorDia(x.neto, ref) + '"><span class="n">' + d + '</span><b>' + sg(x.neto) + '</b><span class="o">' + x.ops + ' op' + (x.ops > 1 ? 's' : '') + '</span></div>'
      : '<div class="cd"><span class="n">' + d + '</span></div>';
    if ((ini + d) % 7 === 0 || d === n) {
      if (d === n) for (var j = (ini + d) % 7; j && j < 7; j++) h += '<div class="cd vac"></div>';
      h += '<div class="cd cs"><b class="' + cls(sem) + '">' + (ops ? sg(sem) : '') + '</b><span class="o">' + (ops ? ops + ' ops' : '') + '</span></div>'; sem = 0; ops = 0;
    }
  }
  return h + '</div>';
}
function verDia(d, x, b) {
  if (!x) return;
  var mags = [...new Set(x.L.map(function (o) { return o.magic; }))];
  var h = '<button class="x" onclick="cerrarModal()">Cerrar</button>' +
    '<h1 style="margin:0 0 2px">' + b.codigo + ' · ' + diaTxt(d) + ' ' + d.slice(0, 4) + '</h1><div class="s">' + b.activo + (hMot ? ' · motor ' + b.nombres[hMot] : '') + ' · hora del servidor de ' + (H.referencia_hora || '—') + '</div>' +
    '<div class="kpis" style="margin-top:10px">' + [['Neto del día', sg(x.neto, 2) + ' $', cls(x.neto)], ['Operaciones', x.ops + ' (' + x.gan + ' ganadas)', '']].concat(mags.length > 1 ? mags.map(function (m) {
      return ['Motor ' + b.nombres[m], sg(x.mot[m], 2) + ' $', cls(x.mot[m])]; }) : []).map(function (k) { return '<div class="kpi"><div>' + k[0] + '</div><b class="' + k[2] + '">' + k[1] + '</b></div>'; }).join('') + '</div>' +
    '<h2>Operaciones del día</h2><div class="box" style="overflow-x:auto"><table class="d"><tr><th>Abrió</th><th>Cerró</th><th>Motor</th><th>Cuenta</th><th>Lado</th><th>Lotes</th><th>Neto $</th></tr>' +
    x.L.map(function (o) { return '<tr><td>' + (o.t0 ? (o.t0.slice(0, 10) === d ? o.t0.slice(11) : o.t0.slice(5)) : '-') + '</td><td>' + o.t1.slice(11) + '</td><td>' + b.nombres[o.magic] + '</td>' +
      '<td><span style="color:' + (D ? colorCta(o.cuenta) : '#8b93a7') + '">●</span> ' + hNom(o.cuenta) + '</td><td>' + (o.lado === 0 ? 'Compra' : o.lado === 1 ? 'Venta' : '-') + '</td><td>' + (o.vol === null ? '-' : f(o.vol, 2)) + '</td>' +
      '<td class="' + cls(o.neto) + '"><b>' + sg(o.neto, 2) + '</b></td></tr>'; }).join('') + '</table></div>';
  $('#modal-in').innerHTML = h; $('#modal').style.display = 'block';
}
function hNom(id) { var c = H.cuentas.find(function (x) { return x.cuenta === id; }); return c ? c.nombre : id; }
function cerrarModal() { $('#modal').style.display = 'none'; }
var VISTAS = { inicio: inicio, real: camino, ranking: ranking, comparar: comparar, historial: historial, diario: diario, freno: freno }, actual = 'inicio';
document.querySelectorAll('nav button').forEach(function (b) { b.onclick = function () {
  actual = b.dataset.v; document.querySelectorAll('nav button').forEach(function (x) { x.classList.toggle('on', x === b); });
  document.querySelectorAll('.vista').forEach(function (v) { v.classList.toggle('on', v.id === 'v-' + actual); }); VISTAS[actual](); window.scrollTo(0, 0); }; });
$('#modal').onclick = function (e) { if (e.target.id === 'modal') $('#modal').style.display = 'none'; };
function cargar() { fetch('/api/resumen').then(function (r) { return r.json(); }).then(function (d) { D = d; H = null; SAL = null;
  $('#gen').textContent = 'Bots en ' + (d.cuentas || []).length + ' cuentas'; VISTAS[actual](); }); }
cargar();
// --- estado de los datos y actualizacion a pedido ---
function mmss(seg) { seg = Math.max(0, Math.round(seg)); return Math.floor(seg / 60) + ':' + ('0' + seg % 60).slice(-2); }
function corto(b) { return b.split(' ')[0]; }
function hora(t) { return t ? new Date(t).toLocaleString('es-PE', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' }) : '—'; }
function pintarEstado(e, activo, t0) {
  var p = e.pedido, listos = 0, partes = e.cuentas.map(function (c) {
    var ok = p && c.actualizado && c.actualizado >= p; if (ok) listos++;
    var tx = corto(c.broker) + (c.real ? ' (real)' : '');
    if (activo) return (ok ? '✓ ' + tx + ' en ' + mmss((Date.parse(c.actualizado) - Date.parse(p)) / 1000) : '⏳ ' + tx);
    return tx + ' ' + hora(c.actualizado);
  });
  var cab;
  if (activo) cab = '<b>Actualizando… ' + mmss((Date.now() - t0) / 1000) + '</b> · ' + listos + ' de ' + e.cuentas.length + ' respondieron';
  else cab = 'Último pedido: <b>' + hora(p) + '</b> (' + (e.origen === 'app' ? 'pedido tuyo' : e.origen || 'arranque de terminales') + ')';
  $('#avisoAct').innerHTML = cab + '<br>' + partes.join(' · ');
  return listos;
}
function verEstado() { fetch('/api/estado').then(function (r) { return r.json(); }).then(function (e) { pintarEstado(e, false); }); }
verEstado();
var tic = null;
function seguirPedido(t0) {
  fetch('/api/estado').then(function (r) { return r.json(); }).then(function (e) {
    var listos = pintarEstado(e, true, t0);
    if (listos === e.cuentas.length || Date.now() - t0 > 8 * 60e3) {
      clearInterval(tic); $('#act').disabled = false; $('#act').textContent = '⟳ Actualizar';
      var fin = listos === e.cuentas.length ? '<b>✓ Listo en ' + mmss((Date.now() - t0) / 1000) + '</b>' :
        '<b>Respondieron ' + listos + ' de ' + e.cuentas.length + ' en 8 min</b> (¿terminal apagado o sin internet?)';
      $('#avisoAct').innerHTML = fin + '<br>' + $('#avisoAct').innerHTML.split('<br>')[1]; cargar();
      setTimeout(verEstado, 20000);
    } else setTimeout(function () { seguirPedido(t0); }, 5000);
  }).catch(function () { setTimeout(function () { seguirPedido(t0); }, 5000); });
}
$('#act').onclick = function () { $('#act').disabled = true; var t0 = Date.now(); $('#act').textContent = '⏳';
  $('#avisoAct').innerHTML = '<b>Enviando pedido…</b>';
  tic = setInterval(function () { $('#act').textContent = '⏳ ' + mmss((Date.now() - t0) / 1000); }, 1000);
  fetch('/api/pedir', { method: 'POST' }).then(function (r) { return r.json(); }).then(function () { seguirPedido(t0); })
  .catch(function () { clearInterval(tic); $('#act').disabled = false; $('#act').textContent = '⟳ Actualizar'; $('#avisoAct').textContent = 'No se pudo enviar el pedido (sin conexión).'; }); };
var pedido; window.addEventListener('beforeinstallprompt', function (e) { e.preventDefault(); pedido = e; $('#instalar').style.display = 'block'; });
$('#instalar').onclick = function () { if (pedido) { pedido.prompt(); pedido = null; $('#instalar').style.display = 'none'; } };
if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js');
</script></body></html>`;
