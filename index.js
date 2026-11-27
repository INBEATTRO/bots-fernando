// bots-fernando — tablero de los bots FERCHO de todos los brokers (v2.1, 27-nov-2026)
// POST /api/ingest (cabecera X-Clave = secreto CLAVE_INGESTA): lo envia el servicio MQL5 de cada terminal
// GET  /api/resumen : cuentas, ranking por motor y cuenta, activos, curvas y comparacion de la misma entrada entre brokers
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
    st.push(env.DB.prepare(`INSERT OR REPLACE INTO deals (cuenta, ticket, posicion, tiempo, simbolo, tipo, entrada, volumen, precio, profit, swap,
        comision, fee, magic, comentario) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)`)
      .bind(id, x.ticket, x.posicion, x.tiempo, x.simbolo, x.tipo, x.entrada, x.volumen, x.precio, x.profit, x.swap, x.comision, x.fee || 0, x.magic, x.comentario || ''));
  }
  st.push(env.DB.prepare('DELETE FROM posiciones WHERE cuenta = ?1').bind(id));
  for (const p of d.posiciones || []) {
    st.push(env.DB.prepare(`INSERT INTO posiciones (cuenta, ticket, simbolo, tipo, volumen, precio, sl, tp, profit, swap, magic, tiempo)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)`)
      .bind(id, p.ticket, p.simbolo, p.tipo, p.volumen, p.precio, p.sl, p.tp, p.profit, p.swap, p.magic, p.tiempo));
  }
  for (let i = 0; i < st.length; i += 90) await env.DB.batch(st.slice(i, i + 90));
  return json({ ok: true, cuenta: id, deals: (d.deals || []).length, posiciones: (d.posiciones || []).length });
}

const ms = t => Date.parse(t.replace(' ', 'T') + 'Z');
const r2 = x => Math.round(x * 100) / 100;

async function resumen(env) {
  const cuentas = (await env.DB.prepare('SELECT * FROM cuentas ORDER BY broker').all()).results;
  // una fila por posicion: entrada, cierre, lado y neto (suma de todos sus deals)
  const pos = (await env.DB.prepare(`SELECT cuenta, magic, posicion, MIN(CASE WHEN entrada=0 THEN tiempo END) AS t0,
        MAX(CASE WHEN entrada>=1 THEN tiempo END) AS t1, MAX(CASE WHEN entrada=0 THEN tipo END) AS lado,
        SUM(profit + swap + comision + fee) AS neto, MAX(entrada) AS cerrada
      FROM deals WHERE tipo IN (0,1) GROUP BY cuenta, magic, posicion`).all()).results;
  const abiertas = (await env.DB.prepare('SELECT cuenta, magic, COUNT(*) AS n, SUM(profit + swap) AS flot FROM posiciones GROUP BY cuenta, magic').all()).results;
  const info = Object.fromEntries(cuentas.map(c => [c.cuenta, c]));
  const nombre = id => corto(info[id]?.broker) || id;

  // cuentas: el capital solo vale si es razonable (un primer deposito de 100 en una demo de 10 000 no sirve)
  const cerr = pos.filter(p => p.cerrada >= 1 && p.t1);
  for (const c of cuentas) {
    c.nombre = corto(c.broker);
    const L = cerr.filter(p => p.cuenta === c.cuenta);
    c.cerrado = r2(L.reduce((a, p) => a + p.neto, 0));
    const hoy = new Date().toISOString().slice(0, 10);
    c.hoy = r2(L.filter(p => p.t1.slice(0, 10) === hoy).reduce((a, p) => a + p.neto, 0));
    if (!c.capital_inicial || c.capital_inicial < c.balance * 0.2) c.capital_inicial = null;
    c.ganancia = c.capital_inicial ? r2(c.balance - c.capital_inicial) : null;
    c.ganancia_pct = c.capital_inicial ? r2((c.balance / c.capital_inicial - 1) * 100) : null;
    // curva: resultado acumulado de lo cerrado en la ventana, por dia
    const dias = {};
    for (const p of L.sort((a, b) => a.t1 < b.t1 ? -1 : 1)) dias[p.t1.slice(0, 10)] = (dias[p.t1.slice(0, 10)] || 0) + p.neto;
    let acc = 0; const base = c.balance - c.cerrado;
    c.curva = Object.entries(dias).map(([d, v]) => { acc += v; return [d, r2(acc / base * 100)]; });
  }

  // ranking por cuenta + motor (solo bots con magic)
  const g = {};
  for (const f of cerr.filter(p => p.magic > 0).sort((a, b) => a.t1 < b.t1 ? -1 : 1)) {
    const k = `${f.cuenta}|${f.magic}`;
    const s = g[k] || (g[k] = { cuenta: f.cuenta, magic: f.magic, ops: 0, gan: 0, neto: 0, bg: 0, bp: 0, racha: 0, racha_max: 0, desde: f.t0 || f.t1, curva: [] });
    s.ops++; s.neto += f.neto;
    if (f.neto > 0) { s.gan++; s.bg += f.neto; s.racha = 0; } else { s.bp -= f.neto; s.racha++; s.racha_max = Math.max(s.racha_max, s.racha); }
    s.curva.push(r2(s.neto));
  }
  for (const a of abiertas.filter(a => a.magic > 0)) {
    const k = `${a.cuenta}|${a.magic}`;
    const s = g[k] || (g[k] = { cuenta: a.cuenta, magic: a.magic, ops: 0, gan: 0, neto: 0, bg: 0, bp: 0, racha: 0, racha_max: 0, curva: [] });
    s.abiertas = a.n; s.flotante = r2(a.flot);
  }
  const ranking = Object.values(g).map(s => {
    const m = MOTORES[s.magic] || ['Otro', String(s.magic), 'Otro'];
    const pf = s.bp > 0 ? s.bg / s.bp : (s.bg > 0 ? 99 : 0);
    return { cuenta: s.cuenta, broker: nombre(s.cuenta), real: info[s.cuenta]?.real || 0, magic: s.magic, bot: m[0], motor: m[1], activo: m[2],
      ops: s.ops, gan: s.gan, neto: r2(s.neto), pf: r2(pf), acierto: s.ops ? r2(s.gan / s.ops * 100) : 0, racha: s.racha, racha_max: s.racha_max,
      abiertas: s.abiertas || 0, flotante: s.flotante || 0, desde: s.desde, curva: s.curva,
      estado: s.ops < 30 ? 'pocas operaciones' : (pf >= 1.15 && s.neto > 0 ? 'rentable' : 'vigilar') };
  }).sort((a, b) => b.neto - a.neto);

  // misma entrada en varios brokers: cada servidor tiene su hora, se estima el desfase con la cuenta de referencia
  const ent = pos.filter(p => p.magic > 0 && p.t0 && MOTORES[p.magic] && p.magic !== 11152026);   // FK-8 usa un magic para 21 mercados: no se compara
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
  const grupos = [];
  for (const p of ent.map(p => ({ ...p, t: ms(p.t0) + desfase[p.cuenta] * 3600e3 })).sort((a, b) => a.t - b.t)) {
    let gr = grupos.find(x => x.magic === p.magic && x.lado === p.lado && Math.abs(x.t - p.t) <= 30 * 60e3 && !x.res[p.cuenta]);
    if (!gr) grupos.push(gr = { magic: p.magic, lado: p.lado, t: p.t, res: {} });
    gr.res[p.cuenta] = p.cerrada >= 1 ? r2(p.neto) : null;   // null = sigue abierta
  }
  const activos = {}; // cuentas donde corre cada magic
  for (const p of ent) (activos[p.magic] ||= new Set()).add(p.cuenta);
  const comparar = {};
  for (const gr of grupos) {
    const k = gr.magic, m = MOTORES[k];
    const c = comparar[k] || (comparar[k] = { magic: k, bot: m[0], motor: m[1], activo: m[2], cuentas: [...activos[k]], senales: 0, en_todas: 0, neto: {}, ops: {}, comun: {} });
    c.senales++;
    const todas = c.cuentas.every(id => id in gr.res);
    if (todas) c.en_todas++;
    if (todas && Object.values(gr.res).every(v => v !== null)) for (const [id, v] of Object.entries(gr.res)) c.comun[id] = r2((c.comun[id] || 0) + v);
    for (const [id, v] of Object.entries(gr.res)) if (v !== null) { c.neto[id] = r2((c.neto[id] || 0) + v); c.ops[id] = (c.ops[id] || 0) + 1; }
  }
  const senales = grupos.filter(gr => Object.keys(gr.res).length >= 2).slice(-80).reverse().map(gr => {
    const m = MOTORES[gr.magic];
    return { fecha: new Date(gr.t).toISOString().slice(0, 16).replace('T', ' '), bot: m[0], motor: m[1], activo: m[2], lado: gr.lado === 0 ? 'Compra' : 'Venta', res: gr.res };
  });

  return { generado: new Date().toISOString(), referencia_hora: ref ? nombre(ref) : null, desfase,
    cuentas, ranking, comparar: Object.values(comparar).filter(c => c.cuentas.length >= 2), senales,
    nombres: Object.fromEntries(cuentas.map(c => [c.cuenta, c.nombre])) };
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
};

const PAGINA = `<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#0e1016"><link rel="manifest" href="/manifest.json"><link rel="icon" href="/icon-192.png">
<link rel="apple-touch-icon" href="/icon-192.png"><title>Bots FERCHO</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
:root{--f:#0e1016;--p:#161a23;--p2:#1d2230;--b:#2a3040;--t:#e8ebf2;--s:#8b93a7;--v:#3ecf8e;--r:#f05d5e;--n:#f0a35d;--a:#6aa6ff}
*{box-sizing:border-box}body{margin:0;background:var(--f);color:var(--t);font:15px/1.45 system-ui,Segoe UI,Roboto,sans-serif;padding-bottom:76px}
header{padding:14px 16px 8px;display:flex;justify-content:space-between;align-items:center;gap:8px}
h1{font-size:19px;margin:0}h2{font-size:15px;margin:22px 0 10px;color:var(--s);font-weight:600;text-transform:uppercase;letter-spacing:.04em}
main{padding:0 16px;max-width:1100px;margin:auto}.s{color:var(--s);font-size:12px}.v{color:var(--v)}.r{color:var(--r)}.n{color:var(--n)}
.chips{display:flex;gap:8px;overflow-x:auto;padding:4px 0 8px}.chip{flex:none;padding:6px 12px;border-radius:20px;border:1px solid var(--b);background:var(--p);color:var(--t);font-size:13px}
.chip.on{background:var(--a);border-color:var(--a);color:#06101f;font-weight:600}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px}
.card{background:var(--p);border:1px solid var(--b);border-radius:14px;padding:12px}.card .big{font-size:22px;font-weight:700;margin:2px 0}
.tag{display:inline-block;padding:1px 7px;border-radius:8px;font-size:11px;border:1px solid var(--b);color:var(--s)}.tag.real{color:var(--n);border-color:var(--n)}
.box{background:var(--p);border:1px solid var(--b);border-radius:14px;padding:12px}
.list .it{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:10px 4px;border-bottom:1px solid var(--b)}
.list .it:last-child{border:0}.it .t1{font-weight:600}.it .t2{font-size:12px;color:var(--s)}.it .val{text-align:right;font-weight:700;white-space:nowrap}
.pos{display:inline-block;width:26px;height:26px;border-radius:50%;background:var(--p2);text-align:center;line-height:26px;font-size:12px;margin-right:8px;flex:none}
.sig{display:grid;grid-template-columns:1fr auto;gap:4px 10px;padding:10px 4px;border-bottom:1px solid var(--b)}.sig:last-child{border:0}
.res{display:flex;gap:6px;flex-wrap:wrap}.res span{background:var(--p2);border-radius:8px;padding:2px 8px;font-size:13px}
nav{position:fixed;bottom:0;left:0;right:0;background:#121520ee;border-top:1px solid var(--b);display:flex;justify-content:space-around;padding:8px 4px calc(8px + env(safe-area-inset-bottom));backdrop-filter:blur(6px)}
nav button{background:none;border:0;color:var(--s);font-size:12px;display:flex;flex-direction:column;align-items:center;gap:2px;padding:2px 10px}
nav button b{font-size:19px;line-height:1}nav button.on{color:var(--a)}
.cv{position:relative;height:300px}.vista{display:none}.vista.on{display:block}canvas{max-width:100%}
#instalar{display:none;background:var(--a);color:#06101f;border:0;border-radius:10px;padding:7px 12px;font-weight:600}
.leyenda{font-size:12px;color:var(--s);margin-top:8px}
</style></head><body>
<header><div><h1>Bots FERCHO</h1><div class="s" id="gen">cargando…</div></div><button id="instalar">Instalar app</button></header>
<main>
<section class="vista on" id="v-inicio">
 <div class="cards" id="cuentas"></div>
 <h2>Top 10 motores (todas las cuentas)</h2><div class="box"><div class="cv"><canvas id="g-top"></canvas></div>
 <div class="leyenda">Ganancia en dólares de lo ya cerrado. Verde gana, rojo pierde.</div></div>
 <h2>Evolución de cada cuenta (% sobre lo cerrado)</h2><div class="box"><canvas id="g-curvas" height="220"></canvas></div>
</section>
<section class="vista" id="v-ranking">
 <div class="chips" id="f-cuenta"></div><div class="chips" id="f-activo"></div>
 <div class="box list" id="lista"></div>
 <div class="leyenda">Rentable = factor de beneficio ≥ 1,15 y ganancia con 30 o más operaciones. Con menos: “pocas operaciones”.</div>
</section>
<section class="vista" id="v-activos">
 <h2>¿Qué activo va primero? (por broker)</h2><div class="box"><div class="cv"><canvas id="g-activos"></canvas></div></div>
 <h2>Por bot (suma de todas las cuentas)</h2><div class="box"><div class="cv"><canvas id="g-bots"></canvas></div></div>
</section>
<section class="vista" id="v-comparar">
 <h2>La misma entrada: ¿cuánto gana en cada broker?</h2><div class="box"><div class="cv"><canvas id="g-comp"></canvas></div>
 <div class="leyenda" id="comp-ley"></div></div>
 <h2>Últimas entradas compartidas</h2><div class="chips" id="f-comp"></div><div class="box" id="senales"></div>
</section>
</main>
<nav><button data-v="inicio" class="on"><b>⌂</b>Inicio</button><button data-v="ranking"><b>☰</b>Ranking</button>
<button data-v="activos"><b>▥</b>Activos</button><button data-v="comparar"><b>⇄</b>Comparar</button></nav>
<script>
var D, G = {}, fC = '', fA = '', fM = '';
var COL = ['#6aa6ff', '#f0a35d', '#3ecf8e', '#c77dff', '#f05d5e', '#4dd0e1', '#ffd166'];
var $ = function (s) { return document.querySelector(s); };
function f(x, d) { d = d === undefined ? 0 : d; return Number(x || 0).toLocaleString('es-PE', { minimumFractionDigits: d, maximumFractionDigits: d }); }
function sg(x) { return (x > 0 ? '+' : '') + f(x); }
function cls(x) { return x > 0 ? 'v' : x < 0 ? 'r' : ''; }
function hace(t) { var m = (Date.now() - new Date(t)) / 60000; return m < 60 ? Math.round(m) + ' min' : m < 1440 ? (m / 60).toFixed(1) + ' h' : Math.round(m / 1440) + ' d'; }
function colorCta(id) { var i = D.cuentas.findIndex(function (c) { return c.cuenta === id; }); return COL[i % COL.length]; }
function nom(id) { return D.nombres[id] || id; }
Chart.defaults.color = '#8b93a7'; Chart.defaults.borderColor = '#2a3040'; Chart.defaults.font.size = 12;
function alto(id, n) { var e = document.getElementById(id).parentElement; if (e.className === 'cv') e.style.height = Math.max(160, n * 30 + 70) + 'px'; }
function grafico(id, cfg) { if (G[id]) G[id].destroy(); G[id] = new Chart(document.getElementById(id), cfg); }
function barrasH(id, etiquetas, valores, colores) {
  alto(id, etiquetas.length);
  grafico(id, { type: 'bar', data: { labels: etiquetas, datasets: [{ data: valores, backgroundColor: colores || valores.map(function (v) { return v >= 0 ? '#3ecf8e' : '#f05d5e'; }), borderRadius: 6 }] },
    options: { indexAxis: 'y', plugins: { legend: { display: false }, tooltip: { callbacks: { label: function (c) { return sg(c.raw) + ' $'; } } } },
      scales: { x: { ticks: { callback: function (v) { return f(v); } } }, y: { ticks: { autoSkip: false } } }, maintainAspectRatio: false } });
}
function inicio() {
  $('#cuentas').innerHTML = D.cuentas.map(function (c) {
    var g = c.ganancia !== null ? c.ganancia : c.cerrado;
    return '<div class="card" style="border-top:3px solid ' + colorCta(c.cuenta) + '"><div><b>' + c.nombre + '</b> <span class="tag' + (c.real ? ' real">REAL' : '">demo') + '</span></div>' +
      '<div class="big">' + f(c.balance) + '</div><div class="s">equidad ' + f(c.equidad) + '</div>' +
      '<div class="' + cls(g) + '">' + sg(g) + ' $' + (c.ganancia_pct !== null ? ' (' + sg(c.ganancia_pct) + ' %)' : ' cerrado') + '</div>' +
      '<div class="s">hoy <span class="' + cls(c.hoy) + '">' + sg(c.hoy) + '</span> · hace ' + hace(c.actualizado) + '</div></div>';
  }).join('');
  var R = D.ranking.filter(function (r) { return r.bot !== 'Otro'; });
  var top = R.slice(0, 10).concat(R.slice(-3).filter(function (r) { return r.neto < 0 && R.indexOf(r) >= 10; }));
  barrasH('g-top', top.map(function (r) { return r.activo + ' · ' + r.bot + ' ' + r.motor + ' · ' + r.broker; }), top.map(function (r) { return r.neto; }));
  var fechas = [...new Set([].concat.apply([], D.cuentas.map(function (c) { return c.curva.map(function (p) { return p[0]; }); })))].sort();
  grafico('g-curvas', { type: 'line', data: { labels: fechas.map(function (d) { return d.slice(5); }), datasets: D.cuentas.map(function (c) {
    var m = Object.fromEntries(c.curva), u = null;
    return { label: c.nombre, data: fechas.map(function (d) { if (d in m) u = m[d]; return u; }), borderColor: colorCta(c.cuenta), tension: .25, pointRadius: 2, spanGaps: true };
  }) }, options: { plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + f(c.raw, 1) + ' %'; } } } }, scales: { y: { ticks: { callback: function (v) { return v + ' %'; } } } } } });
}
function chips(id, items, actual, alElegir) {
  $(id).innerHTML = items.map(function (x) { return '<button class="chip' + (x[0] === actual ? ' on' : '') + '" data-k="' + x[0] + '">' + x[1] + '</button>'; }).join('');
  $(id).querySelectorAll('button').forEach(function (b) { b.onclick = function () { alElegir(b.dataset.k); }; });
}
function ranking() {
  chips('#f-cuenta', [['', 'Todas las cuentas']].concat(D.cuentas.map(function (c) { return [c.cuenta, c.nombre]; })), fC, function (k) { fC = k; ranking(); });
  var act = [...new Set(D.ranking.map(function (r) { return r.activo; }))];
  chips('#f-activo', [['', 'Todos los activos']].concat(act.map(function (a) { return [a, a]; })), fA, function (k) { fA = k; ranking(); });
  var L = D.ranking.filter(function (r) { return (!fC || r.cuenta === fC) && (!fA || r.activo === fA); });
  $('#lista').innerHTML = L.map(function (r, i) {
    var est = r.estado === 'rentable' ? '<span class="tag" style="color:#3ecf8e;border-color:#3ecf8e">rentable</span>' : r.estado === 'vigilar' ? '<span class="tag" style="color:#f05d5e;border-color:#f05d5e">vigilar</span>' : '<span class="tag">pocas ops</span>';
    return '<div class="it"><div style="display:flex;align-items:center"><span class="pos">' + (i + 1) + '</span><div><div class="t1">' + r.activo + ' · ' + r.bot + ' ' + r.motor + '</div>' +
      '<div class="t2"><span style="color:' + colorCta(r.cuenta) + '">●</span> ' + r.broker + (r.real ? ' (real)' : '') + ' · ' + r.ops + ' ops · acierto ' + f(r.acierto) + ' % · PF ' + f(r.pf, 2) +
      ' · perdidas seguidas ' + r.racha + ' (máx ' + r.racha_max + ')' + (r.abiertas ? ' · abierta ' + sg(r.flotante) : '') + '</div></div></div>' +
      '<div class="val ' + cls(r.neto) + '">' + sg(r.neto) + ' $<div>' + est + '</div></div></div>';
  }).join('') || '<div class="s">Sin datos</div>';
}
function activos() {
  var RK = D.ranking.filter(function (r) { return r.bot !== 'Otro'; });
  var act = [...new Set(RK.map(function (r) { return r.activo; }))];
  var tot = act.map(function (a) { return RK.filter(function (r) { return r.activo === a; }).reduce(function (s, r) { return s + r.neto; }, 0); });
  var orden = act.map(function (a, i) { return [a, tot[i]]; }).sort(function (x, y) { return y[1] - x[1]; }).map(function (x) { return x[0]; });
  alto('g-activos', orden.length * D.cuentas.length * 0.7);
  grafico('g-activos', { type: 'bar', data: { labels: orden, datasets: D.cuentas.map(function (c) {
    return { label: c.nombre, backgroundColor: colorCta(c.cuenta), borderRadius: 4, data: orden.map(function (a) {
      return RK.filter(function (r) { return r.activo === a && r.cuenta === c.cuenta; }).reduce(function (s, r) { return s + r.neto; }, 0); }) };
  }) }, options: { indexAxis: 'y', maintainAspectRatio: false, plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + sg(c.raw) + ' $'; } } } } } });
  var bots = [...new Set(RK.map(function (r) { return r.bot + ' ' + r.motor + ' · ' + r.activo; }))];
  var vb = bots.map(function (b) { return [b, RK.filter(function (r) { return r.bot + ' ' + r.motor + ' · ' + r.activo === b; }).reduce(function (s, r) { return s + r.neto; }, 0)]; }).sort(function (x, y) { return y[1] - x[1]; });
  barrasH('g-bots', vb.map(function (x) { return x[0]; }), vb.map(function (x) { return Math.round(x[1]); }));
}
function comparar() {
  var C = D.comparar.filter(function (c) { return Object.keys(c.comun).length >= 2; }).sort(function (a, b) { return b.en_todas - a.en_todas; });
  var ctas = D.cuentas.map(function (c) { return c.cuenta; });
  alto('g-comp', C.length * ctas.length * 0.7);
  grafico('g-comp', { type: 'bar', data: { labels: C.map(function (c) { return c.activo + ' · ' + c.bot + ' ' + c.motor; }), datasets: ctas.map(function (id) {
    return { label: nom(id), backgroundColor: colorCta(id), borderRadius: 4, data: C.map(function (c) { return c.comun[id] === undefined ? null : c.comun[id]; }) };
  }) }, options: { indexAxis: 'y', maintainAspectRatio: false, plugins: { tooltip: { callbacks: { label: function (c) { return c.dataset.label + ': ' + sg(c.raw) + ' $'; } } } } } });
  $('#comp-ley').innerHTML = 'Barras = suma en dólares SOLO de las entradas que abrieron en todos sus brokers (comparación justa). Misma señal = mismo motor, mismo lado y entrada con menos de 30 min de diferencia; la hora de cada servidor se ajusta sola (horas en hora de ' + D.referencia_hora + '). ' +
    C.map(function (c) { return '<br><b>' + c.activo + ' ' + c.bot + ' ' + c.motor + '</b>: ' + c.en_todas + ' de ' + c.senales + ' señales abrieron en todos (' + f(c.senales ? c.en_todas / c.senales * 100 : 0) + ' %). Total con todo: ' + c.cuentas.map(function (id) { return nom(id) + ' ' + sg(c.neto[id] || 0); }).join(' · '); }).join('');
  var mot = [...new Set(D.senales.map(function (s) { return s.activo + ' · ' + s.bot + ' ' + s.motor; }))];
  chips('#f-comp', [['', 'Todos']].concat(mot.map(function (m) { return [m, m]; })), fM, function (k) { fM = k; comparar(); });
  $('#senales').innerHTML = D.senales.filter(function (s) { return !fM || s.activo + ' · ' + s.bot + ' ' + s.motor === fM; }).map(function (s) {
    return '<div class="sig"><div><b>' + s.activo + ' · ' + s.bot + ' ' + s.motor + '</b> <span class="s">' + s.lado + '</span></div><div class="s">' + s.fecha + '</div>' +
      '<div class="res" style="grid-column:1/3">' + Object.keys(s.res).map(function (id) { var v = s.res[id];
        return '<span><span style="color:' + colorCta(id) + '">●</span> ' + nom(id) + ' <b class="' + cls(v) + '">' + (v === null ? 'abierta' : sg(v)) + '</b></span>'; }).join('') + '</div></div>';
  }).join('') || '<div class="s">Aún no hay entradas compartidas.</div>';
}
var VISTAS = { inicio: inicio, ranking: ranking, activos: activos, comparar: comparar }, actual = 'inicio';
document.querySelectorAll('nav button').forEach(function (b) { b.onclick = function () {
  actual = b.dataset.v; document.querySelectorAll('nav button').forEach(function (x) { x.classList.toggle('on', x === b); });
  document.querySelectorAll('.vista').forEach(function (v) { v.classList.toggle('on', v.id === 'v-' + actual); }); VISTAS[actual](); window.scrollTo(0, 0); }; });
function cargar() { fetch('/api/resumen').then(function (r) { return r.json(); }).then(function (d) { D = d;
  $('#gen').textContent = 'Actualizado ' + new Date(d.generado).toLocaleString('es-PE') + ' · se refresca solo'; VISTAS[actual](); }); }
cargar(); setInterval(cargar, 120000);
var pedido; window.addEventListener('beforeinstallprompt', function (e) { e.preventDefault(); pedido = e; $('#instalar').style.display = 'block'; });
$('#instalar').onclick = function () { if (pedido) { pedido.prompt(); pedido = null; $('#instalar').style.display = 'none'; } };
if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js');
</script></body></html>`;
