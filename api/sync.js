// Shared family log, stored in the owner's MongoDB. The connection string lives only in Vercel (MONGODB_URI).
// A family is found by a hash of its private code, so the code itself is never stored here.
const { MongoClient } = require('mongodb');
const { createHash, randomUUID } = require('crypto');
const PAGE = 500, MAX_ITEMS = 60000, MAX_FAMILIES = +process.env.MAX_FAMILIES || 5;
const CODE = /^[A-Za-z0-9]{32}$/, KEY = /^[blc]:[a-z0-9:.]{1,60}$/;
const hash = c => createHash('sha256').update(c).digest('hex');
let ready = null;
function connect() {
  if (!process.env.MONGODB_URI) throw Object.assign(new Error('missing'), { why: 'missing' });
  return ready ||= (async () => {
    const c = new MongoClient(process.env.MONGODB_URI.trim(), { serverSelectionTimeoutMS: 7000, maxPoolSize: 5 });
    await c.connect(); const db = c.db('babysense');
    await db.collection('items').createIndex({ f: 1, s: 1, _id: 1 });
    return db;
  })().catch(e => { ready = null; throw e; });
}
const reason = e => e.why || (e.code === 18 || e.code === 8000 || /auth/i.test(e.message) ? 'password' : /Invalid scheme|Invalid connection|URI|ENOTFOUND|querySrv|Protocol and host|escaped/i.test(e.message) ? 'address' : /^MongoServerSelection|^MongoNetwork/.test(e.name) ? 'network' : 'other');
module.exports = async (req, res) => {
  const send = (n, o) => { res.setHeader('Cache-Control', 'no-store'); res.setHeader('Content-Type', 'application/json'); res.statusCode = n; res.end(JSON.stringify(o)); };
  try {
    if (req.method === 'GET') { await (await connect()).command({ ping: 1 }); return send(200, { ok: true }); } // says only whether the database answers
    if (req.method !== 'POST') return send(405, { error: 'method' });
    let q; try { q = typeof req.body === 'string' ? JSON.parse(req.body) : req.body; } catch { return send(400, { error: 'body' }); }
    if (!q || typeof q.code !== 'string' || !CODE.test(q.code)) return send(400, { error: 'code' });
    const db = await connect(), fams = db.collection('families'), items = db.collection('items');
    if (q.a === 'create') {
      if (await fams.countDocuments({}) >= MAX_FAMILIES) return send(403, { error: 'full' });
      await fams.insertOne({ _id: randomUUID(), code: hash(q.code), made: Date.now() }); return send(200, { ok: true });
    }
    const fam = await fams.findOne({ code: hash(q.code) }); if (!fam) return send(401, { error: 'unknown' });
    if (q.a === 'rotate') { // old invite links and every other phone stop working
      if (typeof q.next !== 'string' || !CODE.test(q.next)) return send(400, { error: 'code' });
      await fams.updateOne({ _id: fam._id }, { $set: { code: hash(q.next) } }); return send(200, { ok: true });
    }
    if (q.a === 'erase') { await fams.deleteOne({ _id: fam._id }); await items.deleteMany({ f: fam._id }); return send(200, { ok: true }); }
    if (q.a === 'push') {
      if (!Array.isArray(q.items) || q.items.length > PAGE) return send(400, { error: 'items' });
      for (const x of q.items) if (!x || typeof x.k !== 'string' || !KEY.test(x.k) || typeof x.d !== 'string' && x.d !== null || x.d?.length > 8000) return send(400, { error: 'item' });
      if (await items.countDocuments({ f: fam._id }) + q.items.length > MAX_ITEMS) return send(413, { error: 'full' });
      const s = Date.now();
      if (q.items.length) await items.bulkWrite(q.items.map(x => ({ replaceOne: { filter: { _id: fam._id + '|' + x.k }, replacement: { f: fam._id, k: x.k, d: x.d, s }, upsert: true } })), { ordered: false });
      return send(200, { ok: true });
    }
    if (q.a === 'pull') { // everything changed since a moment, oldest first, in pages
      const now = Date.now(), since = Number.isFinite(q.since) ? q.since : 0, after = q.after && Number.isFinite(q.after.s) && typeof q.after.k === 'string' ? q.after : null;
      const from = after ? { $or: [{ s: { $gt: after.s } }, { s: after.s, _id: { $gt: fam._id + '|' + after.k } }] } : { s: { $gte: since } };
      const list = await items.find({ f: fam._id, ...from }).sort({ s: 1, _id: 1 }).limit(PAGE).toArray(), end = list[list.length - 1];
      return send(200, { now, items: list.map(x => ({ k: x.k, d: x.d })), next: list.length === PAGE ? { s: end.s, k: end.k } : null });
    }
    return send(400, { error: 'action' });
  } catch (e) { const why = reason(e); console.error('sync', why, e.name, e.code || ''); return send(503, { error: 'database', why }); }
};
