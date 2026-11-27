// bots-fernando — tablero de los bots FERCHO de todos los brokers (27-nov-2026)
// POST /api/ingest  (cabecera X-Clave = secreto CLAVE_INGESTA): lo envia el servicio MQL5 de cada terminal
// GET  /api/resumen : cuentas + ranking por bot/motor/cuenta
// GET  /            : tablero
// Los numeros los calcula este codigo con reglas fijas; la IA (fase 3) solo redacta.

const MOTORES = {
  11022026: ['FT-3', 'E1', 'Nasdaq'], 11022027: ['FT-3', 'E2', 'Nasdaq'], 11022028: ['FT-3', 'E3', 'Nasdaq'],
  11072026: ['FB-3', 'E1', 'BTC'], 11072027: ['FB-3', 'E2', 'BTC'], 11072028: ['FB-3', 'E3', 'BTC'],
  11102026: ['FD-3', 'E1', 'US30'], 11102027: ['FD-3', 'E2', 'US30'], 11102028: ['FD-3', 'E3', 'US30'],
  11102036: ['FP-3', 'E1', 'S&P 500'], 11102037: ['FP-3', 'E2', 'S&P 500'], 11102038: ['FP-3', 'E3', 'S&P 500'],
  11122026: ['FO-3', 'E1', 'Oro'], 11122027: ['FO-3', 'E2', 'Oro'], 11122028: ['FO-3', 'E3', 'Oro'],
  11122036: ['FG-3', 'E1', 'GBPCAD'], 11122037: ['FG-3', 'E2', 'GBPCAD'], 11122038: ['FG-3', 'E3', 'GBPCAD'],
  11122046: ['FE-3', 'E1', 'ETH'], 11122047: ['FE-3', 'E2', 'ETH'], 11122048: ['FE-3', 'E3', 'ETH'],
  11152026: ['FK-8', 'cartera', 'Multidivisa'],
};

const json = (o, s = 200) => new Response(JSON.stringify(o), { status: s, headers: { 'content-type': 'application/json; charset=utf-8' } });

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

// resultado neto por posicion cerrada (suma de todos sus deals) y estadisticas por cuenta+magic
async function resumen(env) {
  const cuentas = (await env.DB.prepare('SELECT * FROM cuentas ORDER BY broker').all()).results;
  const filas = (await env.DB.prepare(`SELECT cuenta, magic, posicion, MIN(tiempo) AS t0, MAX(tiempo) AS t1,
        SUM(profit + swap + comision + fee) AS neto, MAX(entrada) AS cerrada
      FROM deals WHERE magic > 0 AND tipo IN (0,1) GROUP BY cuenta, magic, posicion HAVING MAX(entrada) >= 1 ORDER BY t1`).all()).results;
  const abiertas = (await env.DB.prepare('SELECT cuenta, magic, COUNT(*) AS n, SUM(profit + swap) AS flot FROM posiciones GROUP BY cuenta, magic').all()).results;
  const g = {};
  for (const f of filas) {
    const k = `${f.cuenta}|${f.magic}`;
    const s = g[k] || (g[k] = { cuenta: f.cuenta, magic: f.magic, ops: 0, gan: 0, neto: 0, bruto_g: 0, bruto_p: 0, racha: 0, racha_max: 0, desde: f.t0, curva: [] });
    s.ops++; s.neto += f.neto;
    if (f.neto > 0) { s.gan++; s.bruto_g += f.neto; s.racha = 0; } else { s.bruto_p -= f.neto; s.racha++; s.racha_max = Math.max(s.racha_max, s.racha); }
    s.curva.push(Math.round(s.neto * 100) / 100);
  }
  for (const a of abiertas) {
    const k = `${a.cuenta}|${a.magic}`;
    const s = g[k] || (g[k] = { cuenta: a.cuenta, magic: a.magic, ops: 0, gan: 0, neto: 0, bruto_g: 0, bruto_p: 0, racha: 0, racha_max: 0, curva: [] });
    s.abiertas = a.n; s.flotante = a.flot;
  }
  const real = Object.fromEntries(cuentas.map(c => [c.cuenta, c.real]));
  const ranking = Object.values(g).map(s => {
    const m = MOTORES[s.magic] || ['?', String(s.magic), '?'];
    return { ...s, bot: m[0], motor: m[1], activo: m[2], real: real[s.cuenta] || 0,
      pf: s.bruto_p > 0 ? s.bruto_g / s.bruto_p : (s.bruto_g > 0 ? 99 : 0),
      acierto: s.ops ? s.gan / s.ops : 0,
      estado: s.ops < 30 ? 'pocas operaciones' : (s.bruto_p > 0 && s.bruto_g / s.bruto_p >= 1.15 && s.neto > 0 ? 'rentable' : 'vigilar') };
  }).sort((a, b) => b.neto - a.neto);
  return { generado: new Date().toISOString(), cuentas, ranking };
}

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    try {
      if (u.pathname === '/api/ingest' && req.method === 'POST') return await ingest(req, env);
      if (u.pathname === '/api/resumen') return json(await resumen(env));
      if (u.pathname === '/' || u.pathname === '/index.html') return new Response(PAGINA, { headers: { 'content-type': 'text/html; charset=utf-8' } });
      return json({ error: 'no existe' }, 404);
    } catch (e) {
      return json({ ok: false, error: String(e) }, 500);
    }
  },
};

const PAGINA = `<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bots FERCHO</title><style>
:root{--f:#0e1016;--p:#161a23;--b:#2a3040;--t:#e3e6ee;--s:#8b93a7;--v:#3ecf8e;--r:#f05d5e;--n:#f0a35d}
*{box-sizing:border-box}body{margin:0;background:var(--f);color:var(--t);font:14px/1.45 system-ui,Segoe UI,Roboto,sans-serif}
header{padding:16px;border-bottom:1px solid var(--b);display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px}
h1{font-size:18px;margin:0}main{padding:16px;max-width:1300px;margin:auto}.s{color:var(--s);font-size:12px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:12px;margin-bottom:20px}
.card{background:var(--p);border:1px solid var(--b);border-radius:10px;padding:12px}.card b{font-size:20px}
table{width:100%;border-collapse:collapse;background:var(--p);border:1px solid var(--b);border-radius:10px;overflow:hidden}
th,td{padding:7px 9px;border-bottom:1px solid var(--b);text-align:right;white-space:nowrap}th{color:var(--s);font-weight:500;font-size:12px}
td:nth-child(-n+4),th:nth-child(-n+4){text-align:left}.v{color:var(--v)}.r{color:var(--r)}.n{color:var(--n)}
.wrap{overflow-x:auto}.tag{padding:2px 7px;border-radius:9px;font-size:11px;border:1px solid var(--b)}
select{background:var(--p);color:var(--t);border:1px solid var(--b);border-radius:6px;padding:4px}
</style></head><body><header><div><h1>Bots FERCHO · todos los brokers</h1><div class="s" id="gen"></div></div>
<div>Cuenta: <select id="filtro"><option value="">todas</option></select></div></header>
<main><div class="cards" id="cuentas"></div><div class="wrap"><table><thead><tr><th>#</th><th>Bot · motor</th><th>Activo</th><th>Cuenta</th>
<th>Real $</th><th>Ops</th><th>Acierto</th><th>PF</th><th>Perd. seguidas máx</th><th>Racha ahora</th><th>Abiertas / flotante</th><th>Estado</th></tr></thead>
<tbody id="tabla"></tbody></table></div><p class="s">Estado: "rentable" = PF ≥ 1,15 y neto &gt; 0 con 30 o más operaciones; con menos, "pocas operaciones".
Se compara con lo simulado en la fase 2.</p></main>
<script>
const $=s=>document.querySelector(s), f=(x,d=2)=>Number(x||0).toLocaleString('es-PE',{minimumFractionDigits:d,maximumFractionDigits:d});
let D;
function hace(t){const m=(Date.now()-new Date(t))/60000;return m<60?Math.round(m)+' min':(m/60).toFixed(1)+' h'}
function pintar(){const fc=$('#filtro').value;
 $('#cuentas').innerHTML=D.cuentas.map(c=>{const g=c.capital_inicial?c.balance-c.capital_inicial:null;
  return '<div class="card"><div class="s">'+c.broker+' · '+c.login+(c.real?' · <span class="n">REAL</span>':' · demo')+'</div><b>'+f(c.balance)+'</b> <span class="s">'+c.moneda+'</span>'+
  '<div class="s">equidad '+f(c.equidad)+(g!==null?' · <span class="'+(g>=0?'v':'r')+'">'+(g>=0?'+':'')+f(g)+'</span>':'')+'</div>'+
  '<div class="s">actualizado hace '+hace(c.actualizado)+'</div></div>'}).join('');
 const rows=D.ranking.filter(r=>!fc||r.cuenta===fc);
 $('#tabla').innerHTML=rows.map((r,i)=>'<tr><td>'+(i+1)+'</td><td>'+r.bot+' '+r.motor+'</td><td>'+r.activo+'</td><td>'+r.cuenta+(r.real?' <span class="n">REAL</span>':'')+'</td>'+
  '<td class="'+(r.neto>=0?'v':'r')+'">'+f(r.neto)+'</td><td>'+r.ops+'</td><td>'+f(r.acierto*100,0)+'%</td><td>'+(r.ops?f(r.pf):'-')+'</td>'+
  '<td>'+r.racha_max+'</td><td class="'+(r.racha>2?'r':'')+'">'+r.racha+'</td><td>'+(r.abiertas?r.abiertas+' / '+f(r.flotante):'-')+'</td>'+
  '<td><span class="tag '+(r.estado==='rentable'?'v':r.estado==='vigilar'?'r':'')+'">'+r.estado+'</span></td></tr>').join('');}
fetch('/api/resumen').then(r=>r.json()).then(d=>{D=d;$('#gen').textContent='Datos al '+new Date(d.generado).toLocaleString('es-PE');
 for(const c of d.cuentas){const o=document.createElement('option');o.value=c.cuenta;o.textContent=c.cuenta;$('#filtro').append(o)}
 $('#filtro').onchange=pintar;pintar()});
</script></body></html>`;
