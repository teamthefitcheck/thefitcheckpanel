'use strict';
require('dotenv').config();

const express    = require('express');
const { MongoClient, ObjectId } = require('mongodb');
const crypto     = require('crypto');
const nodemailer = require('nodemailer');
const path       = require('path');
const fs         = require('fs');

// ─── Config ──────────────────────────────────────────────────────────────────
const PORT        = process.env.PORT || 3001;
const SHOP_NAME   = process.env.SHOP_NAME || '';
let SHOP_DOMAIN = `${SHOP_NAME}.myshopify.com`;
const CLIENT_ID   = process.env.SHOPIFY_CLIENT_ID   || '';
const CLIENT_SEC  = process.env.SHOPIFY_CLIENT_SECRET || '';
const SERVER_URL  = (process.env.SERVER_URL || `http://localhost:${PORT}`).trim().replace(/\/+$/, '');
const BRAND_NAME  = process.env.BRAND_NAME || 'Fit Check';
// The whole panel runs on India Standard Time (Asia/Kolkata, UTC+5:30). Stored order timestamps are canonical UTC ('...Z').
const IST_TZ = 'Asia/Kolkata';
const IST_OFFSET_MS = 5.5 * 3600 * 1000;
const toUtcZ = (v) => { const d = new Date(v); return isNaN(d) ? v : d.toISOString().replace(/\.\d{3}Z$/, 'Z'); };
const istDayStartUtc = (day) => toUtcZ(new Date(`${day}T00:00:00+05:30`));
const istDayEndUtc = (day) => toUtcZ(new Date(`${day}T23:59:59+05:30`));
const istDateStr = (v) => new Date(new Date(v).getTime() + IST_OFFSET_MS).toISOString().slice(0, 10);
const istMonthStr = (v) => istDateStr(v).slice(0, 7);
const MONGO_URI   = process.env.MONGO_URI  || '';
const ADMIN_PASS  = process.env.ADMIN_PASSWORD || 'admin123';

let SHOPIFY_TOKEN = process.env.SHOPIFY_ACCESS_TOKEN || '';

// WhatsApp Cloud API (Meta Graph API) — order confirmation messages
const WA_CLOUD_API       = 'https://graph.facebook.com/v21.0';
const WA_CLOUD_TOKEN     = process.env.WA_CLOUD_TOKEN || '';
const WA_CLOUD_PHONE_ID  = process.env.WA_CLOUD_PHONE_NUMBER_ID || '';
const WA_CLOUD_WABA_ID   = process.env.WA_CLOUD_WABA_ID || '';
const WA_CLOUD_VERIFY_TOKEN = 'fitcheck_wa_cloud_verify';
const COD_ADVANCE_AMOUNT = 99;

// ─── MongoDB ─────────────────────────────────────────────────────────────────
let mdb;
async function connectMongo() {
  const client = new MongoClient(MONGO_URI);
  await client.connect();
  mdb = client.db();
  console.log('✅  MongoDB connected');
  // Indexes
  await Promise.allSettled([
    mdb.collection('admin_sessions').createIndex({ token: 1 }, { unique: true }),
    mdb.collection('admin_sessions').createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    mdb.collection('staff_profiles').createIndex({ username: 1 }, { unique: true }),
    mdb.collection('order_stage').createIndex({ shopify_id: 1 }),
    mdb.collection('return_requests').createIndex({ request_id: 1 }, { unique: true }),
    mdb.collection('audit_log').createIndex({ created_at: -1 }),
    mdb.collection('shipsagar_cron_log').createIndex({ started_at: -1 }),
  ]);
}

// ─── Express ─────────────────────────────────────────────────────────────────
const app = express();
app.use('/webhooks', express.raw({ type: 'application/json' }));
app.use(express.json({ limit: '15mb' }));
app.use(express.static('.'));

// CORS
app.use((req, res, next) => {
  const origins = (process.env.ALLOWED_ORIGINS || '*').split(',').map(s => s.trim());
  const origin  = req.headers.origin || '';
  if (origins.includes('*') || origins.includes(origin)) {
    res.setHeader('Access-Control-Allow-Origin', origins.includes('*') ? '*' : origin);
  }
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,DELETE,OPTIONS');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

// ─── Shopify Helpers ─────────────────────────────────────────────────────────
async function shopifyREST(path, opts = {}) {
  const url = `https://${SHOP_DOMAIN}/admin/api/2025-01${path}`;
  const res  = await fetch(url, {
    ...opts,
    headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json', ...(opts.headers || {}) },
  });
  if (!res.ok) throw new Error(`Shopify ${res.status}: ${await res.text()}`);
  return res.json();
}

async function shopifyGQL(query, variables = {}) {
  const res = await fetch(`https://${SHOP_DOMAIN}/admin/api/2025-01/graphql.json`, {
    method: 'POST',
    headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables }),
  });
  return res.json();
}

async function fetchAllOrders(status = 'any', createdAtMin, createdAtMax, { onPage } = {}) {
  const query = buildOrderQuery(status, createdAtMin, createdAtMax);
  const gql = `
    query($first:Int!,$query:String,$after:String){
      orders(first:$first,query:$query,after:$after,sortKey:CREATED_AT,reverse:true){
        pageInfo{hasNextPage endCursor}
        edges{node{
          id name createdAt
          totalPriceSet{shopMoney{amount}}
          subtotalPriceSet{shopMoney{amount}}
          totalShippingPriceSet{shopMoney{amount}}
          totalDiscountsSet{shopMoney{amount}}
          netPaymentSet{shopMoney{amount}}
          displayFinancialStatus displayFulfillmentStatus
          email phone tags
          customer{firstName lastName email phone}
          lineItems(first:10){edges{node{id title quantity vendor sku product{id} originalUnitPriceSet{shopMoney{amount}} variant{title}}}}
          fulfillments{status trackingInfo{number url company} createdAt}
          discountApplications(first:5){edges{node{...on DiscountCodeApplication{code}}}}
          note
        }}
      }
    }`;
  let after = null;
  let all = [];
  for (let i = 0; i < 40; i++) { // safety cap: 40 * 250 = 10,000 orders max
    const data = await shopifyGQL(gql, { first: 250, query, after });
    const conn = data?.data?.orders;
    if (!conn) break;
    const orders = conn.edges.map(e => normaliseOrder(e.node));
    all = all.concat(orders);
    if (i === 0 && onPage) onPage(all.slice()); // fire callback with first page so caller can respond fast
    if (!conn.pageInfo?.hasNextPage) break;
    after = conn.pageInfo.endCursor;
  }
  return all;
}

function buildOrderQuery(status, min, max) {
  const parts = [];
  if (status !== 'any') parts.push(`status:${status}`);
  if (min) parts.push(`created_at:>='${min}'`);
  if (max) parts.push(`created_at:<='${max}'`);
  return parts.join(' ') || 'status:any';
}

function normaliseOrder(node) {
  const id = node.id.replace('gid://shopify/Order/', '');
  const totalPrice  = parseFloat(node.totalPriceSet?.shopMoney?.amount || 0);
  const netPayment  = parseFloat(node.netPaymentSet?.shopMoney?.amount || 0);
  const outstanding = Math.max(0, totalPrice - netPayment);
  return {
    id,
    shopify_id: id,
    name: node.name,
    created_at: node.createdAt,
    total_price:       totalPrice,
    subtotal_price:    parseFloat(node.subtotalPriceSet?.shopMoney?.amount || 0),
    total_shipping:    parseFloat(node.totalShippingPriceSet?.shopMoney?.amount || 0),
    total_discounts:   parseFloat(node.totalDiscountsSet?.shopMoney?.amount || 0),
    total_outstanding: outstanding,
    total_paid:        netPayment,
    discount_codes:    (node.discountApplications?.edges || []).map(e => ({ code: e.node?.code })).filter(d => d.code),
    financial_status: node.displayFinancialStatus?.toLowerCase(),
    fulfillment_status: node.displayFulfillmentStatus?.toLowerCase(),
    email: node.email || node.customer?.email || '',
    phone: node.phone || node.customer?.phone || '',
    tags: node.tags || [],
    customer: node.customer,
    shipping_address: node.shippingAddress,
    line_items: (node.lineItems?.edges || []).map(e => ({
      id: e.node.id.replace('gid://shopify/LineItem/', ''),
      title: e.node.title,
      variant_title: e.node.variant?.title || '',
      quantity: e.node.quantity,
      vendor: e.node.vendor,
      sku: e.node.sku,
      price: parseFloat(e.node.originalUnitPriceSet?.shopMoney?.amount || 0),
      product_id: e.node.product?.id?.replace('gid://shopify/Product/', '') || null,
    })),
    fulfillments: (node.fulfillments || []).map(f => ({
      status: f.status,
      tracking_number: f.trackingInfo?.[0]?.number,
      tracking_url: f.trackingInfo?.[0]?.url,
      company: f.trackingInfo?.[0]?.company,
      created_at: f.createdAt,
    })),
    note: node.note,
  };
}

// ─── Order Stage ─────────────────────────────────────────────────────────────
const STAGE_ORDER = ['new','hold','confirmed','partial_collected','ready','pickup','transit','ofd','ndr','delivered','rto','cancelled','misc'];
function isStageAfter(stage, than) {
  return STAGE_ORDER.indexOf(stage || 'new') > STAGE_ORDER.indexOf(than);
}
function higherStage(a, b) {
  const ai = STAGE_ORDER.indexOf(a || 'new');
  const bi = STAGE_ORDER.indexOf(b || 'new');
  return ai >= bi ? (a || 'new') : (b || 'new');
}

const OS = {
  async get(shopify_id) {
    return mdb.collection('order_stage').findOne({ shopify_id: String(shopify_id) }, { projection: { _id: 0 } });
  },
  async upsert(shopify_id, fields) {
    await mdb.collection('order_stage').updateOne(
      { shopify_id: String(shopify_id) },
      { $set: { shopify_id: String(shopify_id), ...fields } },
      { upsert: true }
    );
  },
};

// ─── Orders DB ───────────────────────────────────────────────────────────────
// Normalise a Shopify REST order (webhook payload or /orders/:id.json) into our stored shape
function normaliseOrderREST(o) {
  const totalPrice   = parseFloat(o.total_price   || 0);
  const outstanding  = parseFloat(o.total_outstanding ?? o.total_price ?? 0);
  const paidAmount   = Math.max(0, totalPrice - outstanding);
  return {
    shopify_id:          String(o.id),
    name:                o.name,
    created_at:          toUtcZ(o.created_at),
    updated_at:          o.updated_at || o.created_at,
    total_price:         totalPrice,
    subtotal_price:      parseFloat(o.subtotal_price  || 0),
    total_discounts:     parseFloat(o.total_discounts || 0),
    total_shipping:      parseFloat(o.total_shipping_price_set?.shop_money?.amount || 0),
    total_outstanding:   outstanding,
    total_paid:          paidAmount,
    payment_gateway:     o.payment_gateway || '',
    discount_codes:      (o.discount_codes || []).map(d => ({ code: d.code, amount: parseFloat(d.amount || 0), type: d.type })),
    financial_status:    (o.financial_status || '').toLowerCase(),
    fulfillment_status:  (o.fulfillment_status || '').toLowerCase(),
    // Customer's own checkout shipping choice (Shopify's real shipping_lines
    // title) — used to detect Express/Super Express orders for the bulk-ship
    // air-only-courier enforcement. "COD Charges" is a separate surcharge
    // line, never the actual mode.
    shipping_method: (() => {
      const l = (o.shipping_lines || []).find(sl => !/^cod\b/i.test(sl.title || ''));
      return l?.title || '';
    })(),
    email:               o.email || o.contact_email || '',
    phone:               o.phone || '',
    tags:                o.tags ? o.tags.split(',').map(t => t.trim()).filter(Boolean) : [],
    note:                o.note || '',
    customer: o.customer ? {
      firstName: o.customer.first_name || '',
      lastName:  o.customer.last_name  || '',
      email:     o.customer.email      || '',
      phone:     o.customer.phone      || '',
    } : null,
    shipping_address: o.shipping_address || o.billing_address || null,
    line_items: (o.line_items || []).map(li => ({
      id:            String(li.id),
      title:         li.title,
      variant_title: li.variant_title && li.variant_title !== 'Default Title' ? li.variant_title : '',
      quantity:      li.quantity,
      price:         parseFloat(li.price || 0),
      sku:           li.sku || '',
      vendor:        li.vendor || '',
      product_id:    li.product_id ? String(li.product_id) : null,
    })),
    fulfillments: (o.fulfillments || []).map(f => ({
      status:          f.status,
      tracking_number: f.tracking_numbers?.[0] || f.tracking_number || '',
      tracking_url:    f.tracking_urls?.[0]    || f.tracking_url    || '',
      company:         f.tracking_company      || '',
      created_at:      f.created_at,
    })),
    _synced_at: new Date().toISOString(),
  };
}

const ODB = {
  async upsert(order) {
    const doc = normaliseOrderREST(order);
    await mdb.collection('orders').updateOne(
      { shopify_id: doc.shopify_id },
      { $set: doc },
      { upsert: true }
    );
    return doc;
  },
  async ensureIndexes() {
    const col = mdb.collection('orders');
    await col.createIndex({ shopify_id: 1 }, { unique: true });
    await col.createIndex({ created_at: -1 });
    await col.createIndex({ name: 1 });
  },
};

// ─── ID Counter ──────────────────────────────────────────────────────────────
async function nextId(col) {
  const r = await mdb.collection('id_counters').findOneAndUpdate(
    { _id: col },
    { $inc: { seq: 1 } },
    { upsert: true, returnDocument: 'after' }
  );
  return r.seq;
}

// ─── Audit Log ───────────────────────────────────────────────────────────────
function auditLog(actor, action, target, meta = {}) {
  mdb.collection('audit_log').insertOne({ actor, action, target, meta, created_at: new Date() }).catch(() => {});
}

// ─── Admin Auth ──────────────────────────────────────────────────────────────
const ADMIN_SESSION_MS = 14 * 24 * 3600 * 1000; // sliding: stays signed in while used at least once every 14 days
async function adminAuth(req, res, next) {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  if (!token) return res.status(401).json({ error: 'Unauthorized' });
  const s = await mdb.collection('admin_sessions').findOne({ token });
  if (!s) return res.status(401).json({ error: 'Unauthorized' });
  if (Date.now() > s.expiresAt) {
    await mdb.collection('admin_sessions').deleteOne({ token });
    return res.status(401).json({ error: 'Session expired' });
  }
  await mdb.collection('admin_sessions').updateOne({ token }, { $set: { expiresAt: Date.now() + ADMIN_SESSION_MS } });
  next();
}

app.post('/admin/login', async (req, res) => {
  const { password } = req.body || {};
  if (password !== ADMIN_PASS) return res.status(401).json({ error: 'Invalid password' });
  const token = crypto.randomBytes(32).toString('hex');
  await mdb.collection('admin_sessions').insertOne({ token, expiresAt: Date.now() + ADMIN_SESSION_MS, created_at: new Date() });
  res.json({ token, brand: BRAND_NAME });
});

app.post('/admin/logout', adminAuth, async (req, res) => {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  await mdb.collection('admin_sessions').deleteOne({ token });
  res.json({ ok: true });
});

// ─── Staff Auth ───────────────────────────────────────────────────────────────
async function staffAuth(req, res, next) {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  if (!token) return res.status(401).json({ error: 'Unauthorized' });
  const s = await mdb.collection('staff_sessions').findOne({ token });
  if (!s) return res.status(401).json({ error: 'Unauthorized' });
  if (Date.now() > s.expiresAt) {
    await mdb.collection('staff_sessions').deleteOne({ token });
    return res.status(401).json({ error: 'Session expired' });
  }
  await mdb.collection('staff_sessions').updateOne({ token }, { $set: { expiresAt: Date.now() + ADMIN_SESSION_MS } });
  req.staffUsername = s.username;
  next();
}

app.post('/staff/login', async (req, res) => {
  try {
    const { username, password } = req.body || {};
    if (!username || !password) return res.status(400).json({ error: 'username and password required' });
    const profile = await mdb.collection('staff_profiles').findOne({ username: username.toLowerCase().trim() });
    if (!profile) return res.status(401).json({ error: 'Invalid credentials' });
    const hash = crypto.createHash('sha256').update(password).digest('hex');
    if (hash !== profile.password_hash) return res.status(401).json({ error: 'Invalid credentials' });
    const token = crypto.randomBytes(32).toString('hex');
    await mdb.collection('staff_sessions').updateOne({ username }, { $set: { token, username, expiresAt: Date.now() + ADMIN_SESSION_MS } }, { upsert: true });
    res.json({ token, username, name: profile.name, brand: BRAND_NAME });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/staff/logout', staffAuth, async (req, res) => {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  await mdb.collection('staff_sessions').deleteOne({ token });
  res.json({ ok: true });
});

app.get('/staff/profile', staffAuth, async (req, res) => {
  const p = await mdb.collection('staff_profiles').findOne({ username: req.staffUsername }, { projection: { _id: 0, password_hash: 0 } });
  res.json(p || { username: req.staffUsername });
});

// ─── Staff Management (admin) ────────────────────────────────────────────────
app.get('/admin/staff', adminAuth, async (req, res) => {
  const staff = await mdb.collection('staff_profiles').find({}, { projection: { password_hash: 0 } }).toArray();
  res.json(staff);
});

app.post('/admin/staff', adminAuth, async (req, res) => {
  try {
    const { username, name, password } = req.body || {};
    if (!username || !password) return res.status(400).json({ error: 'username and password required' });
    const hash = crypto.createHash('sha256').update(password).digest('hex');
    await mdb.collection('staff_profiles').insertOne({ username: username.toLowerCase().trim(), name: name || username, password_hash: hash, created_at: new Date() });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.delete('/admin/staff/:username', adminAuth, async (req, res) => {
  await mdb.collection('staff_profiles').deleteOne({ username: req.params.username });
  res.json({ ok: true });
});

// ─── Image Enrichment ────────────────────────────────────────────────────────
const imageCache = new Map();
async function enrichOrderImages(order) {
  const productIds = [...new Set((order.line_items || []).map(li => li.product_id).filter(Boolean))];
  await Promise.all(productIds.map(async pid => {
    if (imageCache.has(pid)) return;
    try {
      const d = await shopifyREST(`/products/${pid}.json?fields=id,image,images`);
      imageCache.set(pid, d.product?.image?.src || d.product?.images?.[0]?.src || null);
    } catch { imageCache.set(pid, null); }
  }));
  return {
    ...order,
    line_items: (order.line_items || []).map(li => ({
      ...li,
      image_url: imageCache.get(li.product_id) || null,
    })),
  };
}

// Builds a single header image for a WhatsApp order-confirmation template: a
// collage of up to 4 distinct product photos when the order has 2+, else that
// one product's photo, else the given fallback. Ported from croscrow's
// equivalent — same tile/grid layout and "+N" badge for orders with more than
// 4 distinct items. Never throws; any failure just falls back silently.
async function buildProductCollageUrl(imageUrls) {
  const allUrls = (imageUrls || []).filter(Boolean);
  if (allUrls.length < 2) return null;
  const urls = allUrls.slice(0, 4);
  const extra = allUrls.length - urls.length;
  try {
    const sharp = require('sharp');
    const tile = 450, gap = 8;
    const tiles = await Promise.all(urls.map(async url => {
      const r = await fetch(url);
      if (!r.ok) return null;
      const buf = Buffer.from(await r.arrayBuffer());
      return sharp(buf).resize(tile, tile, { fit: 'cover' }).toBuffer();
    }));
    const valid = tiles.filter(Boolean);
    if (valid.length < 2) return null;

    let width, height, composite;
    if (valid.length <= 3) {
      width = valid.length * tile + (valid.length - 1) * gap;
      height = tile;
      composite = valid.map((buf, i) => ({ input: buf, left: i * (tile + gap), top: 0 }));
    } else {
      width = 2 * tile + gap;
      height = 2 * tile + gap;
      composite = valid.map((buf, i) => ({ input: buf, left: (i % 2) * (tile + gap), top: Math.floor(i / 2) * (tile + gap) }));
    }

    if (extra > 0) {
      const last = composite[composite.length - 1];
      const badgeSvg = `<svg width="${tile}" height="${tile}" xmlns="http://www.w3.org/2000/svg">
        <rect width="${tile}" height="${tile}" fill="black" fill-opacity="0.55"/>
        <text x="50%" y="50%" font-size="${Math.round(tile * 0.3)}" fill="white" font-family="Arial, sans-serif" font-weight="bold" text-anchor="middle" dominant-baseline="central">+${extra}</text>
      </svg>`;
      composite.push({ input: Buffer.from(badgeSvg), left: last.left, top: last.top });
    }

    const jpeg = await sharp({ create: { width, height, channels: 3, background: '#ffffff' } })
      .composite(composite)
      .jpeg({ quality: 88 })
      .toBuffer();

    const dir = path.join(__dirname, 'collages');
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    const fname = `${crypto.randomBytes(8).toString('hex')}.jpg`;
    fs.writeFileSync(path.join(dir, fname), jpeg);

    try {
      const cutoff = Date.now() - 24 * 60 * 60 * 1000;
      for (const f of fs.readdirSync(dir)) {
        const fp = path.join(dir, f);
        if (fs.statSync(fp).mtimeMs < cutoff) fs.unlinkSync(fp);
      }
    } catch {}

    return `${SERVER_URL}/collages/${fname}`;
  } catch (e) {
    console.error('❌ buildProductCollageUrl:', e.message);
    return null;
  }
}

async function confirmationHeaderImage(enrichedOrder, fallback) {
  const urls = [...new Set((enrichedOrder?.line_items || []).map(li => li.image_url).filter(Boolean))];
  if (urls.length >= 2) {
    const collageUrl = await buildProductCollageUrl(urls);
    if (collageUrl) return collageUrl;
  }
  return urls[0] || fallback;
}

// ─── Orders ──────────────────────────────────────────────────────────────────
// ── helpers to read orders from MongoDB ──────────────────────────────────────
function buildMongoDateFilter(from, to) {
  const f = {};
  if (from) f.$gte = istDayStartUtc(from);
  if (to)   f.$lte = istDayEndUtc(to);
  return Object.keys(f).length ? f : null;
}

async function getOrdersFromDB(from, to) {
  const query = {};
  const dateFilter = buildMongoDateFilter(from, to);
  if (dateFilter) query.created_at = dateFilter;
  return mdb.collection('orders')
    .find(query, { projection: { _id: 0 } })
    .sort({ created_at: -1 })
    .toArray();
}

function mergeOrderWithStage(o, stageMap) {
  const sid = o.shopify_id || String(o.id);
  const st = stageMap[sid] || {};
  const shopifyFulfillment = (o.fulfillments || []).find(f => f.tracking_number);
  return {
    ...o,
    id: o.shopify_id || o.id,
    _stage:        st.stage        || 'new',
    _awb:          st.awb          || shopifyFulfillment?.tracking_number || '',
    _courier:      st.courier      || shopifyFulfillment?.company         || '',
    _tracking_url: st.tracking_url || shopifyFulfillment?.tracking_url    || '',
  };
}

// TEMP diagnostic: lists shop brand logo + recently uploaded image files, to find the real
// fitcheck logo asset. Remove after use.
app.get('/admin/diag/shop-files', adminAuth, async (req, res) => {
  try {
    const data = await shopifyGQL(`query {
      shop { name }
      files(first: 40, query: "media_type:IMAGE", sortKey: CREATED_AT, reverse: true) {
        edges { node { ... on MediaImage { image { url altText } createdAt } } }
      }
    }`);
    res.json(data);
  } catch (e) {
    console.error('GET /admin/diag/shop-files:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// TEMP diagnostic: compares live Shopify orders in a date range against the local DB cache,
// to find orders that never synced (e.g. during a backend outage). Remove after use.
app.get('/admin/diag/order-sync-check', adminAuth, async (req, res) => {
  try {
    const { from, to } = req.query;
    if (!from || !to) return res.status(400).json({ error: 'from and to query params required (ISO dates)' });

    let rawOrders = [];
    let page = await shopifyREST(`/orders.json?status=any&limit=250&created_at_min=${encodeURIComponent(from)}&created_at_max=${encodeURIComponent(to)}&order=id+asc`);
    rawOrders = rawOrders.concat(page.orders || []);
    for (let i = 0; i < 40 && (page.orders || []).length === 250; i++) {
      const lastId = page.orders[page.orders.length - 1]?.id;
      if (!lastId) break;
      page = await shopifyREST(`/orders.json?status=any&limit=250&created_at_min=${encodeURIComponent(from)}&created_at_max=${encodeURIComponent(to)}&order=id+asc&since_id=${lastId}`);
      rawOrders = rawOrders.concat(page.orders || []);
    }
    const seen = new Map();
    rawOrders.forEach(o => seen.set(o.id, o));
    const shopifyOrders = Array.from(seen.values());

    const dbOrders = await getOrdersFromDB(from, to);
    const dbIds = new Set(dbOrders.map(o => String(o.shopify_id || o.id)));
    const missing = shopifyOrders.filter(o => !dbIds.has(String(o.id)));

    const shipsagarLogs = await mdb.collection('shipsagar_cron_log').find({}, { projection: { _id: 0 } }).sort({ _id: -1 }).limit(1).toArray();

    res.json({
      range: { from, to },
      shopify_order_count: shopifyOrders.length,
      db_order_count: dbOrders.length,
      missing_count: missing.length,
      missing_orders: missing.map(o => ({ id: o.id, name: o.name, created_at: o.created_at, financial_status: o.financial_status, total_price: o.total_price })),
      last_shipsagar_cron_log: shipsagarLogs[0] || null,
    });
  } catch (e) {
    console.error('GET /admin/diag/order-sync-check:', e.message);
    res.status(500).json({ error: e.message });
  }
});

app.get('/orders', adminAuth, async (req, res) => {
  try {
    const { from, to, stage, q, payment } = req.query;
    const [allOrders, stages] = await Promise.all([
      getOrdersFromDB(from, to),
      mdb.collection('order_stage').find({}, { projection: { shopify_id: 1, stage: 1, awb: 1, courier: 1, tracking_url: 1, _id: 0 } }).toArray(),
    ]);
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s]));
    let orders = allOrders.map(o => mergeOrderWithStage(o, stageMap));
    if (stage)   orders = orders.filter(o => o._stage === stage);
    if (payment) orders = orders.filter(o => o.financial_status?.includes(payment.toLowerCase()));
    if (q) {
      const lq = q.toLowerCase();
      orders = orders.filter(o =>
        o.name?.toLowerCase().includes(lq) ||
        `${o.customer?.firstName||''} ${o.customer?.lastName||''}`.toLowerCase().includes(lq) ||
        o.email?.toLowerCase().includes(lq)
      );
    }
    res.json({ orders, total: orders.length });
  } catch (e) { console.error('GET /orders:', e.message); res.status(500).json({ error: e.message }); }
});

app.get('/orders/stats', adminAuth, async (req, res) => {
  try {
    const { from, to } = req.query;
    const [allOrders, stages] = await Promise.all([
      getOrdersFromDB(from, to),
      mdb.collection('order_stage').find({}, { projection: { shopify_id: 1, stage: 1, _id: 0 } }).toArray(),
    ]);
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s.stage]));
    const stats = {
      total: allOrders.length,
      delivered: 0, transit: 0, ofd: 0, pickup: 0, rto: 0, ndr: 0,
      pending: 0, ready: 0, cancelled: 0, misc: 0,
      revenue: 0, revenue_dispatched: 0, revenue_pending: 0, revenue_delivered: 0, revenue_rto: 0,
      cod: 0, prepaid: 0, partial: 0,
      cod_revenue: 0, prepaid_revenue: 0, partial_revenue: 0, partial_outstanding: 0,
      aov: 0,
    };
    for (const o of allOrders) {
      const st = stageMap[o.shopify_id || String(o.id)] || 'new';
      const price = o.total_price || 0;
      const fs = (o.financial_status || '').toLowerCase();

      // Stage buckets
      if (st === 'delivered')                               { stats.delivered++; stats.revenue_delivered += price; }
      else if (st === 'transit')                            { stats.transit++; stats.revenue_dispatched += price; }
      else if (st === 'ofd')                                { stats.ofd++; stats.revenue_dispatched += price; }
      else if (st === 'ndr')                                { stats.ndr++; stats.revenue_dispatched += price; }
      else if (st === 'pickup')                             { stats.pickup++; stats.revenue_dispatched += price; }
      else if (st === 'rto')                                { stats.rto++; stats.revenue_rto += price; }
      else if (st === 'ready')                              { stats.ready++; stats.revenue_dispatched += price; }
      else if (st === 'cancelled')                          { stats.cancelled++; }
      else if (st === 'misc')                               { stats.misc++; stats.revenue_pending += price; }
      else /* new, confirmed, partial_collected */          { stats.pending++; stats.revenue_pending += price; }

      // delivered revenue also counts as dispatched value
      if (st === 'delivered') stats.revenue_dispatched += price;

      // Payment mix
      if (fs === 'partially_paid')      { stats.partial++; stats.partial_revenue += price; stats.partial_outstanding += (o.total_outstanding || 0); }
      else if (fs === 'paid')           { stats.prepaid++; stats.prepaid_revenue += price; }
      else                              { stats.cod++; stats.cod_revenue += price; }

      stats.revenue += price;
    }
    stats.aov = stats.total ? stats.revenue / stats.total : 0;
    res.json(stats);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Finance stats — pre-fills the P&L calculator with live data
app.get('/admin/finance-stats', adminAuth, async (req, res) => {
  try {
    const { period = '30d' } = req.query;
    let since = null;
    if (period === '7d')  since = new Date(Date.now() - 7  * 86400000).toISOString();
    if (period === '30d') since = new Date(Date.now() - 30 * 86400000).toISOString();
    if (period === '90d') since = new Date(Date.now() - 90 * 86400000).toISOString();

    const orderQuery = since
      ? { created_at: { $gte: since }, fulfillment_status: 'fulfilled' }
      : { fulfillment_status: 'fulfilled' };

    const fulfilledOrders = await mdb.collection('orders').find(orderQuery, {
      projection: { shopify_id: 1, total_price: 1, _id: 0 }
    }).toArray();

    const ids = fulfilledOrders.map(o => o.shopify_id);
    const stages = await mdb.collection('order_stage').find(
      { shopify_id: { $in: ids } },
      { projection: { shopify_id: 1, stage: 1, _id: 0 } }
    ).toArray();
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s.stage]));

    let totalRevenue = 0, deliveredCount = 0, rtoCount = 0, terminalCount = 0;
    for (const o of fulfilledOrders) {
      totalRevenue += parseFloat(o.total_price || 0);
      const stage = stageMap[o.shopify_id];
      if (stage === 'delivered') { deliveredCount++; terminalCount++; }
      else if (stage === 'rto')  { rtoCount++;       terminalCount++; }
    }

    const totalOrders  = fulfilledOrders.length;
    const aov          = totalOrders > 0 ? totalRevenue / totalOrders : 0;
    const rtoRate      = terminalCount > 0 ? (rtoCount / terminalCount) * 100 : 0;
    const deliveryRate = 100 - rtoRate;

    res.json({ totalOrders, totalRevenue: Math.round(totalRevenue), aov: Math.round(aov), rtoRate: parseFloat(rtoRate.toFixed(1)), deliveryRate: parseFloat(deliveryRate.toFixed(1)), deliveredCount, rtoCount, terminalCount, period });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Must be before /orders/:id to avoid being swallowed by the wildcard
app.get('/orders/audience', adminAuth, async (req, res) => {
  try {
    const { from, to } = req.query;
    const doc = await mdb.collection('settings').findOne({}, { projection: { audience_segments: 1, _id: 0 } });
    const segments = doc?.audience_segments || [];
    if (!segments.length) return res.json({ segments: [] });

    const query = {};
    const df = buildMongoDateFilter(from, to);
    if (df) query.created_at = df;
    const orders = await mdb.collection('orders').find(query, { projection: { tags: 1, total_price: 1, _id: 0 } }).toArray();

    const result = segments.map(seg => {
      const tagSet = new Set((seg.tags || []).map(t => t.toLowerCase()));
      const matched = orders.filter(o => {
        const orderTags = Array.isArray(o.tags) ? o.tags : (o.tags||'').split(',');
        return orderTags.some(t => tagSet.has(t.trim().toLowerCase()));
      });
      const revenue = matched.reduce((s, o) => s + (o.total_price || 0), 0);
      return { id: seg.id, name: seg.name, color: seg.color, count: matched.length, revenue };
    });

    const total = orders.length;
    res.json({ segments: result, total });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/orders/:id', adminAuth, async (req, res) => {
  try {
    const sid = req.params.id;
    let order = await mdb.collection('orders').findOne({ shopify_id: sid }, { projection: { _id: 0 } });
    if (!order) {
      // not yet in DB — fetch from Shopify and cache it
      const { order: raw } = await shopifyREST(`/orders/${sid}.json`);
      order = await ODB.upsert(raw);
    }
    const st = await OS.get(sid);
    // enrich with product images
    const productIds = [...new Set((order.line_items || []).map(li => li.product_id).filter(Boolean))];
    await Promise.all(productIds.map(async pid => {
      if (imageCache.has(pid)) return;
      try { const d = await shopifyREST(`/products/${pid}.json?fields=id,image,images`); imageCache.set(pid, d.product?.image?.src || d.product?.images?.[0]?.src || null); }
      catch { imageCache.set(pid, null); }
    }));
    const enriched = { ...order, line_items: (order.line_items || []).map(li => ({ ...li, image_url: imageCache.get(li.product_id) || null })) };
    const shopifyFulfillment = (order.fulfillments || []).find(f => f.tracking_number);
    res.json({ ...enriched, _stage: st?.stage || 'new', _awb: st?.awb || shopifyFulfillment?.tracking_number || '', _courier: st?.courier || shopifyFulfillment?.company || '', _tracking_url: st?.tracking_url || shopifyFulfillment?.tracking_url || '' });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.put('/orders/:id/stage', adminAuth, async (req, res) => {
  try {
    const { stage, awb, courier, tracking_url, note } = req.body || {};
    const fields = { updated_at: new Date().toISOString() };
    if (stage)        fields.stage        = stage;
    if (awb)          fields.awb          = awb;
    if (courier)      fields.courier      = courier;
    if (tracking_url) fields.tracking_url = tracking_url;
    if (note)         fields.note         = note;
    await OS.upsert(req.params.id, fields);
    auditLog('admin', 'update_stage', req.params.id, { stage, awb });
    // If an AWB was just set/changed here (not via the fulfillments webhook), register it
    // with ShipSagar right away instead of waiting for the next cron sweep to catch it.
    if (awb) {
      (async () => {
        try {
          const rec = await OS.get(req.params.id);
          if (rec?.shipsagar_pushed) return;
          const s = await mdb.collection('settings').findOne({}, { projection: { shipsagar_auto_enabled: 1, _id: 0 } });
          if (s?.shipsagar_auto_enabled === false) return;
          const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
          if (!creds) return;
          const { order: o } = await shopifyREST(`/orders/${req.params.id}.json?fields=id,name,email,customer,phone,created_at`);
          if (!shipsagarEligible(o.created_at)) return;
          await shipsagarPushShipment({
            awb, courierCode: toShipSagarCourierCode(courier || rec?.courier), orderNo: o.name,
            customerName: shipsagarCustomerName(o), email: o.email || o.contact_email || '', mobileNo: o.phone || o.customer?.phone || '',
          });
          await mdb.collection('order_stage').updateOne({ shopify_id: req.params.id }, { $set: { shipsagar_pushed: true } });
          console.log(`[stage-update] ShipSagar registered AWB ${awb} for ${o.name}`);
        } catch (e) { console.error('[stage-update] ShipSagar push error:', e.message); }
      })();
    }
    // Send stage email
    if (stage) {
      try {
        let order = await mdb.collection('orders').findOne({ shopify_id: String(req.params.id) }, { projection: { _id: 0 } });
        if (!order) { const { order: raw } = await shopifyREST(`/orders/${req.params.id}.json`); order = await ODB.upsert(raw); }
        const email = order.email || order.contact_email;
        const awbVal = awb || (await OS.get(req.params.id))?.awb || '';
        const courierVal = courier || (await OS.get(req.params.id))?.courier || '';
        const trackingUrl = tracking_url || (awbVal ? trackingUrlForCourier(courierVal, awbVal) : '');
        console.log(`[stage-email] order=${order.name} stage=${stage} email=${email||'none'}`);
        if (email) {
          let html, subject;
          const imageMap = await fetchProductImages((order.line_items || []).map(li => li.product_id).filter(Boolean));
          if (stage === 'confirmed') { html = templateOrderConfirmed(order, imageMap); subject = `Your order ${order.name} is confirmed! 🎉`; }
          else if (stage === 'pickup')   { html = templateShipped({ order, awb: awbVal, courier: courierVal, trackingUrl, imageMap }); subject = `Your order ${order.name} has shipped! 🚚`; }
          else if (stage === 'transit')  { html = templateInTransit({ order, awb: awbVal, courier: courierVal, trackingUrl, imageMap }); subject = `Your order ${order.name} is on the way 📦`; }
          else if (stage === 'ofd')      { html = templateOFD({ order, awb: awbVal, courier: courierVal, trackingUrl, imageMap }); subject = `Your order ${order.name} is out for delivery today! 🛵`; }
          else if (stage === 'delivered'){ html = templateDelivered({ order, imageMap }); subject = `Your order ${order.name} has been delivered ✅`; }
          else if (stage === 'partial_collected'){ html = templatePartialCollected({ order, imageMap }); subject = `Partial payment received for ${order.name} — balance due on delivery`; }
          if (html && !(await isStageEmailEnabled(stage))) {
            console.log(`[stage-email] ${stage} email disabled in Settings — skipping`);
          } else if (html) {
            const rec2 = await OS.get(req.params.id);
            const alreadySent = (rec2?.emails_sent || []).includes(stage);
            if (!alreadySent) {
              sendEmail({ to: email, subject, html })
                .then(async () => {
                  await mdb.collection('order_stage').updateOne({ shopify_id: String(req.params.id) }, { $addToSet: { emails_sent: stage } });
                  console.log(`[stage-email] sent ${stage} email to ${email}`);
                })
                .catch(e => console.error(`[stage-email] failed for ${stage}:`, e.message));
            } else {
              console.log(`[stage-email] skipped ${stage} email — already sent`);
            }
          } else {
            console.log(`[stage-email] no template for stage=${stage}, skipping`);
          }
        }
      } catch(e) { console.error('[stage-email] error:', e.message); }
    }
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Staff order routes
app.get('/staff/orders', staffAuth, async (req, res) => {
  try {
    const [allOrders, stages] = await Promise.all([
      getOrdersFromDB(null, null),
      mdb.collection('order_stage').find({}, { projection: { shopify_id: 1, stage: 1, awb: 1, courier: 1, _id: 0 } }).toArray(),
    ]);
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s]));
    const orders = allOrders
      .map(o => mergeOrderWithStage(o, stageMap))
      .filter(o => ['confirmed','ready','pickup','transit'].includes(o._stage));
    res.json({ orders });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.put('/staff/orders/:id/stage', staffAuth, async (req, res) => {
  try {
    const { stage, awb, courier, tracking_url } = req.body || {};
    const allowed = ['ready','pickup','transit'];
    if (stage && !allowed.includes(stage)) return res.status(400).json({ error: 'Staff can only set: ready, pickup, transit' });
    const fields = { updated_at: new Date().toISOString() };
    if (stage) fields.stage = stage;
    if (awb)   fields.awb   = awb;
    if (courier) fields.courier = courier;
    if (tracking_url) fields.tracking_url = tracking_url;
    await OS.upsert(req.params.id, fields);
    auditLog('staff:' + req.staffUsername, 'update_stage', req.params.id, { stage, awb });
    if (awb) {
      (async () => {
        try {
          const rec = await OS.get(req.params.id);
          if (rec?.shipsagar_pushed) return;
          const s = await mdb.collection('settings').findOne({}, { projection: { shipsagar_auto_enabled: 1, _id: 0 } });
          if (s?.shipsagar_auto_enabled === false) return;
          const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
          if (!creds) return;
          const { order: o } = await shopifyREST(`/orders/${req.params.id}.json?fields=id,name,email,customer,phone,created_at`);
          if (!shipsagarEligible(o.created_at)) return;
          await shipsagarPushShipment({
            awb, courierCode: toShipSagarCourierCode(courier || rec?.courier), orderNo: o.name,
            customerName: shipsagarCustomerName(o), email: o.email || o.contact_email || '', mobileNo: o.phone || o.customer?.phone || '',
          });
          await mdb.collection('order_stage').updateOne({ shopify_id: req.params.id }, { $set: { shipsagar_pushed: true } });
          console.log(`[staff-stage-update] ShipSagar registered AWB ${awb} for ${o.name}`);
        } catch (e) { console.error('[staff-stage-update] ShipSagar push error:', e.message); }
      })();
    }
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Email ───────────────────────────────────────────────────────────────────
async function getSmtpConfig() {
  return mdb.collection('email_config').findOne({}, { projection: { _id: 0 } });
}

let _smtpTransporter = null;
let _smtpTransporterKey = null;

function getSmtpTransporter(cfg) {
  const port = cfg.port || 587;
  const secure = cfg.secure != null ? cfg.secure : (port === 465);
  const key = `${cfg.host}:${port}:${cfg.user}`;
  if (_smtpTransporter && _smtpTransporterKey === key) return _smtpTransporter;
  if (_smtpTransporter) _smtpTransporter.close();
  _smtpTransporter = nodemailer.createTransport({
    host: cfg.host, port, secure,
    auth: { user: cfg.user, pass: cfg.pass },
    tls: { rejectUnauthorized: false },
    pool: true,
    maxConnections: 3,
    connectionTimeout: 20000,  // time to establish TCP connection
    greetingTimeout: 20000,    // time to receive SMTP greeting
    socketTimeout: 30000,      // time of inactivity on the socket
  });
  _smtpTransporterKey = key;
  return _smtpTransporter;
}

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

// Per-stage on/off switch for customer-facing transactional emails — admin
// alert emails (hold_admin, ndr_admin) are not gated by this.
const STAGE_EMAIL_KEYS = ['confirmed', 'pickup', 'transit', 'ofd', 'delivered', 'rto', 'partial_collected', 'hold', 'ndr'];
async function isStageEmailEnabled(stage) {
  const doc = await mdb.collection('settings').findOne({}, { projection: { stage_email_toggles: 1, _id: 0 } });
  return doc?.stage_email_toggles?.[stage] !== false;
}

app.get('/admin/global-email-enabled', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { global_email_enabled: 1, _id: 0 } });
  res.json({ enabled: doc?.global_email_enabled !== false });
});

app.post('/admin/global-email-enabled', adminAuth, async (req, res) => {
  try {
    const { enabled } = req.body || {};
    await mdb.collection('settings').updateOne({}, { $set: { global_email_enabled: !!enabled, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/stage-email-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { stage_email_toggles: 1, _id: 0 } });
  const toggles = doc?.stage_email_toggles || {};
  res.json(Object.fromEntries(STAGE_EMAIL_KEYS.map(k => [k, toggles[k] !== false])));
});

app.post('/admin/stage-email-settings', adminAuth, async (req, res) => {
  try {
    const { stage, enabled } = req.body || {};
    if (!STAGE_EMAIL_KEYS.includes(stage)) return res.status(400).json({ error: 'Invalid stage' });
    await mdb.collection('settings').updateOne({}, { $set: { [`stage_email_toggles.${stage}`]: !!enabled, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

async function isGlobalEmailEnabled() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { global_email_enabled: 1, _id: 0 } });
  return doc?.global_email_enabled !== false;
}

async function sendEmail({ to, subject, html, replyTo }) {
  if (!(await isGlobalEmailEnabled())) { console.log(`[sendEmail] skipped (emails globally off) — ${subject}`); return { skipped: true, reason: 'Emails are switched off — turn on Emails → Stage Email Toggles → global switch.' }; }
  const cfg = await getSmtpConfig();
  if (!cfg) throw new Error('Email not configured. Go to Settings → Email.');
  const transporter = getSmtpTransporter(cfg);
  // Plain-text alternative: HTML-only mail is far more likely to be filtered as spam
  const text = String(html || '').replace(/<style[\s\S]*?<\/style>/gi, '').replace(/<br\s*\/?>|<\/(p|div|tr|h[1-6]|li)>/gi, '\n').replace(/<[^>]+>/g, '').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/\n{3,}/g, '\n\n').trim();
  const mail = { from: `"${BRAND_NAME}" <${cfg.from || cfg.user}>`, to, subject, html, text, replyTo: replyTo || cfg.from || cfg.user };

  const MAX_ATTEMPTS = 4;
  let lastErr;
  for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
    try {
      const info = await transporter.sendMail(mail);
      await mdb.collection('email_log').insertOne({ to, subject, sent_at: new Date(), attempts: attempt, message_id: info.messageId, accepted: info.accepted, rejected: info.rejected, smtp_response: String(info.response || '').slice(0, 200) });
      return { ok: true, messageId: info.messageId, accepted: info.accepted, rejected: info.rejected, response: info.response };
    } catch (e) {
      lastErr = e;
      console.warn(`[sendEmail] attempt ${attempt}/${MAX_ATTEMPTS} failed for ${to} (${subject}): ${e.message}`);
      _smtpTransporter && _smtpTransporter.close();
      _smtpTransporter = null;
      if (attempt < MAX_ATTEMPTS) await sleep(attempt * 5000); // 5s, 10s, 15s backoff
    }
  }
  await mdb.collection('email_log').insertOne({ to, subject, sent_at: new Date(), failed: true, error: lastErr.message, attempts: MAX_ATTEMPTS });
  throw lastErr;
}

// ─── WhatsApp Cloud API (order confirmation) ──────────────────────────────────
// Template names must exactly match what's approved in Meta Business Manager
// for this WABA — replace these once templates are submitted & approved.
const WA_TPL = {
  ORDER_CONFIRMED_PREPAID:     'order_confirmed_prepaid_v2',
  ORDER_CONFIRMED_COD_ADVANCE: 'order_confirmed_cod_advance_v2',
  ORDER_CONFIRM_CANCEL:        'order_confirm_cancel',
};
const WA_TPL_LANG = 'en';
const WA_CLOUD_FALLBACK_IMAGE = `${SERVER_URL}/fitcheck-logo.png`;

const STAGE_WA_KEYS = ['confirmed', 'cod_confirm_ask'];
async function isGlobalWAEnabled() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { global_wa_enabled: 1, _id: 0 } });
  return doc?.global_wa_enabled !== false;
}
async function isStageWAEnabled(stage) {
  const doc = await mdb.collection('settings').findOne({}, { projection: { stage_wa_toggles: 1, _id: 0 } });
  return doc?.stage_wa_toggles?.[stage] !== false;
}

app.get('/admin/global-wa-enabled', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { global_wa_enabled: 1, _id: 0 } });
  res.json({ enabled: doc?.global_wa_enabled !== false });
});
app.post('/admin/global-wa-enabled', adminAuth, async (req, res) => {
  try {
    const { enabled } = req.body || {};
    await mdb.collection('settings').updateOne({}, { $set: { global_wa_enabled: !!enabled, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/stage-wa-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { stage_wa_toggles: 1, _id: 0 } });
  const toggles = doc?.stage_wa_toggles || {};
  res.json(Object.fromEntries(STAGE_WA_KEYS.map(k => [k, toggles[k] !== false])));
});
app.post('/admin/stage-wa-settings', adminAuth, async (req, res) => {
  try {
    const { stage, enabled } = req.body || {};
    if (!STAGE_WA_KEYS.includes(stage)) return res.status(400).json({ error: 'Invalid stage' });
    await mdb.collection('settings').updateOne({}, { $set: { [`stage_wa_toggles.${stage}`]: !!enabled, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

function waConfigured() {
  return !!(WA_CLOUD_TOKEN && WA_CLOUD_PHONE_ID);
}

// Free-form text reply — only deliverable within an open 24h customer-service
// session (e.g. right after the customer just messaged/tapped a button), so
// this is for replying to an inbound message, never for a cold first contact.
async function sendWAPlainText(phone10, text) {
  if (!waConfigured() || !phone10 || phone10.length !== 10) return { sent: false };
  try {
    const res = await fetch(`${WA_CLOUD_API}/${WA_CLOUD_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${WA_CLOUD_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', to: `91${phone10}`, type: 'text', text: { body: text } }),
    });
    const data = await res.json();
    return { sent: !!data?.messages?.[0]?.id, data };
  } catch (e) { console.error('[sendWAPlainText] error:', e.message); return { sent: false }; }
}

// Sends an approved WhatsApp template message via the Cloud API.
// components: header image (optional), body text params, url button suffix (optional).
async function sendWACloudTemplate({ phone10, templateName, lang, headerImageUrl, bodyParams = [], urlButtonParam, buttonsPayload }) {
  if (!waConfigured()) { console.warn('[sendWACloudTemplate] WA Cloud API not configured — skipping', templateName); return { sent: false, reason: 'not_configured' }; }
  if (!phone10 || phone10.length !== 10) { console.warn('[sendWACloudTemplate] invalid phone', phone10); return { sent: false, reason: 'invalid_phone' }; }
  const to = `91${phone10}`;
  const components = [];
  if (headerImageUrl) components.push({ type: 'header', parameters: [{ type: 'image', image: { link: headerImageUrl } }] });
  if (bodyParams.length) components.push({ type: 'body', parameters: bodyParams.map(t => ({ type: 'text', text: String(t ?? '') })) });
  if (urlButtonParam !== undefined) components.push({ type: 'button', sub_type: 'url', index: '0', parameters: [{ type: 'text', text: String(urlButtonParam) }] });
  const body = {
    messaging_product: 'whatsapp',
    to,
    type: 'template',
    template: { name: templateName, language: { code: lang || WA_TPL_LANG }, components },
  };
  try {
    const res = await fetch(`${WA_CLOUD_API}/${WA_CLOUD_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${WA_CLOUD_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    const messageId = data?.messages?.[0]?.id;
    await mdb.collection('wa_send_log').insertOne({ to, template: templateName, sent: !!messageId, message_id: messageId || null, error: messageId ? null : data, sent_at: new Date() });
    if (!messageId) { console.error('[sendWACloudTemplate] failed', templateName, JSON.stringify(data)); return { sent: false, reason: data?.error?.message || 'unknown' }; }
    return { sent: true, messageId };
  } catch (e) {
    console.error('[sendWACloudTemplate] error', templateName, e.message);
    await mdb.collection('wa_send_log').insertOne({ to, template: templateName, sent: false, error: e.message, sent_at: new Date() }).catch(() => {});
    return { sent: false, reason: e.message };
  }
}

// Free-form interactive CTA-URL message — a real tappable link button,
// deliverable within the open 24h session (same window as sendWAPlainText).
async function sendWACtaUrl(phone10, { body, displayText, url, header, footer }) {
  if (!waConfigured() || !phone10 || phone10.length !== 10) return { sent: false };
  try {
    const interactive = {
      type: 'cta_url',
      body: { text: body },
      action: { name: 'cta_url', parameters: { display_text: displayText, url } },
    };
    if (header) interactive.header = { type: 'text', text: header };
    if (footer) interactive.footer = { text: footer };
    const res = await fetch(`${WA_CLOUD_API}/${WA_CLOUD_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${WA_CLOUD_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', to: `91${phone10}`, type: 'interactive', interactive }),
    });
    const data = await res.json();
    const messageId = data?.messages?.[0]?.id;
    if (!messageId) console.error('[sendWACtaUrl] failed:', JSON.stringify(data));
    return { sent: !!messageId, data };
  } catch (e) { console.error('[sendWACtaUrl] error:', e.message); return { sent: false }; }
}

// Free-form interactive LIST message — the tappable main menu. Row `id`s are
// what come back in msg.interactive.list_reply.id on tap.
async function sendWAList(phone10, { header, body, footer, buttonText, rows }) {
  if (!waConfigured() || !phone10 || phone10.length !== 10) return { sent: false };
  try {
    const interactive = {
      type: 'list',
      body: { text: body },
      action: { button: buttonText, sections: [{ rows }] },
    };
    if (header) interactive.header = { type: 'text', text: header };
    if (footer) interactive.footer = { text: footer };
    const res = await fetch(`${WA_CLOUD_API}/${WA_CLOUD_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${WA_CLOUD_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', to: `91${phone10}`, type: 'interactive', interactive }),
    });
    const data = await res.json();
    const messageId = data?.messages?.[0]?.id;
    if (!messageId) console.error('[sendWAList] failed:', JSON.stringify(data));
    return { sent: !!messageId, data };
  } catch (e) { console.error('[sendWAList] error:', e.message); return { sent: false }; }
}

// ── Chat-support bot session (per phone) ──────────────────────────────────
// Tracks which step of the menu flow (awaiting an order id for track /
// return-exchange) a phone number is currently on. Expires after 1h of
// inactivity so a stale session never traps a later, unrelated message.
async function waBotSessionGet(phone10) {
  const doc = await mdb.collection('wa_bot_sessions').findOne({ _id: phone10 });
  if (!doc) return null;
  if (Date.now() - new Date(doc.updated_at).getTime() > 60 * 60 * 1000) return null;
  return doc;
}
async function waBotSessionSet(phone10, data) {
  await mdb.collection('wa_bot_sessions').updateOne(
    { _id: phone10 },
    { $set: { ...data, updated_at: new Date().toISOString() } },
    { upsert: true }
  );
}
async function waBotSessionClear(phone10) {
  await mdb.collection('wa_bot_sessions').deleteOne({ _id: phone10 });
}

function waMainMenuRows() {
  return [
    { id: 'track', title: 'Track Order', description: 'Check your order status' },
    { id: 'rne', title: 'Return / Exchange', description: 'Start a return or exchange' },
    { id: 'human', title: 'Talk to a Human', description: 'Connect with our support team' },
  ];
}
async function waSendMainMenu(phone10) {
  return sendWAList(phone10, {
    header: 'FITCHECK',
    body: 'How can we help you today?',
    footer: 'Tap below to select',
    buttonText: 'View Options',
    rows: waMainMenuRows(),
  });
}

// Sends a ticket-created alert to the admin WhatsApp number (settings.whatsapp_number)
// and every configured support-staff number (settings.support_staff_wa_numbers).
async function notifySupportStaff(text) {
  try {
    const settings = await mdb.collection('settings').findOne({}, { projection: { whatsapp_number: 1, support_staff_wa_numbers: 1, _id: 0 } });
    const numbers = new Set();
    const admin10 = normalizePhone(settings?.whatsapp_number || '');
    if (admin10.length === 10) numbers.add(admin10);
    for (const n of (settings?.support_staff_wa_numbers || [])) {
      const n10 = normalizePhone(n);
      if (n10.length === 10) numbers.add(n10);
    }
    await Promise.all([...numbers].map(n => sendWAPlainText(n, text)));
  } catch (e) { console.error('[notifySupportStaff] error:', e.message); }
}

// Creates a support ticket, notifies admin + staff, and acks the customer.
async function createSupportTicket({ phone, name, orderName, text }) {
  const ticketId = `FC-${Date.now().toString(36).toUpperCase()}`;
  await mdb.collection('support_tickets').insertOne({
    ticket_id: ticketId, phone, name: name || null, order_name: orderName || null,
    text: text || null, status: 'open', created_at: new Date().toISOString(),
  });
  const lines = [
    `🎫 *New Support Ticket* ${ticketId}`,
    `Phone: +91${phone}`,
    name ? `Name: ${name}` : null,
    orderName ? `Order: ${orderName}` : null,
    text ? `Query: ${text}` : null,
  ].filter(Boolean).join('\n');
  await notifySupportStaff(lines);
  return ticketId;
}

function waOrderAddressLine(order) {
  const addr = order.shipping_address || order.billing_address || {};
  return [addr.address1, addr.address2, addr.city, addr.province, addr.zip].filter(Boolean).join(', ');
}
function waOrderItemsList(order) {
  return (order.line_items || []).map(li => `${li.title}${li.variant_title ? ` (${li.variant_title})` : ''} x${li.quantity}`).join(', ');
}

// Sends the appropriate order-confirmation WA template based on financial_status.
// Guards on global/stage toggles and per-order dedup (order_stage.wa_sent[]).
async function sendOrderConfirmationWA(order) {
  try {
    if (!waConfigured()) return;
    if (!(await isGlobalWAEnabled())) { console.log(`[wa] skipped (WA globally off) — ${order.name}`); return; }
    const phone10 = normalizePhone(order.shipping_address?.phone || order.phone || order.billing_address?.phone || '');
    if (phone10.length !== 10) { console.warn(`[wa] ${order.name} — no valid phone, skipping`); return; }

    const sid = String(order.id || order.shopify_id);
    const stageRec = await OS.get(sid);
    const alreadySent = stageRec?.wa_sent || [];
    const itemsList = waOrderItemsList(order);
    const addressLine = waOrderAddressLine(order);
    const total = Number(order.total_price || 0);
    const orderSlug = `${order.name}`.replace('#', '');

    const enriched = await enrichOrderImages(order).catch(() => null);
    const headerImageUrl = await confirmationHeaderImage(enriched, WA_CLOUD_FALLBACK_IMAGE);

    const markSent = (key) => mdb.collection('order_stage').updateOne({ shopify_id: sid }, { $addToSet: { wa_sent: key } });

    if (order.financial_status === 'paid') {
      if (!(await isStageWAEnabled('confirmed')) || alreadySent.includes('confirmed')) return;
      const result = await sendWACloudTemplate({
        phone10,
        templateName: WA_TPL.ORDER_CONFIRMED_PREPAID,
        headerImageUrl,
        bodyParams: [order.name, itemsList, addressLine, total.toFixed(0)],
        urlButtonParam: `${orderSlug}`,
      });
      if (result.sent) { await markSent('confirmed'); console.log(`[wa] prepaid confirmation sent — ${order.name}`); }
    } else if (order.financial_status === 'partially_paid') {
      if (!(await isStageWAEnabled('confirmed')) || alreadySent.includes('confirmed')) return;
      const remaining = Math.max(0, total - COD_ADVANCE_AMOUNT);
      const result = await sendWACloudTemplate({
        phone10,
        templateName: WA_TPL.ORDER_CONFIRMED_COD_ADVANCE,
        headerImageUrl,
        bodyParams: [order.name, itemsList, addressLine, String(COD_ADVANCE_AMOUNT), remaining.toFixed(0)],
        urlButtonParam: `${orderSlug}`,
      });
      if (result.sent) { await markSent('confirmed'); console.log(`[wa] advance-COD confirmation sent — ${order.name}`); }
    } else {
      // pure COD — ask customer to confirm or cancel via interactive template buttons
      if (!(await isStageWAEnabled('cod_confirm_ask')) || alreadySent.includes('cod_confirm_ask')) return;
      const result = await sendWACloudTemplate({
        phone10,
        templateName: WA_TPL.ORDER_CONFIRM_CANCEL,
        headerImageUrl,
        bodyParams: [order.name, itemsList, addressLine, total.toFixed(0)],
      });
      if (result.sent) {
        await markSent('cod_confirm_ask');
        // Remember which order this WAMID belongs to, so the inbound button-tap webhook can resolve it back
        await mdb.collection('wa_pending_confirm').updateOne(
          { message_id: result.messageId },
          { $set: { message_id: result.messageId, shopify_id: sid, order_name: order.name, phone: phone10, created_at: new Date() } },
          { upsert: true }
        );
        console.log(`[wa] COD confirm/cancel ask sent — ${order.name}`);
      }
    }
  } catch (e) { console.error('[wa] sendOrderConfirmationWA error:', e.message); }
}

function trackButton(trackingUrl, awb, courier, label = 'Track Your Order →') {
  const c = (courier || '').toLowerCase();
  const fallback = awb ? (
    c.includes('delhivery') ? `https://www.delhivery.com/track/package/${awb}` :
    c.includes('shiprocket') ? `https://shiprocket.co/tracking/${awb}` :
    `https://shiprocket.co/tracking/${awb}`
  ) : '#';
  const url = (trackingUrl && trackingUrl.startsWith('http')) ? trackingUrl : fallback;
  return `<div style="text-align:center;margin:28px 0;">
    <a href="${url}" target="_blank" style="display:inline-block;padding:13px 32px;background:#111;color:#fff;border-radius:8px;font-size:15px;font-weight:700;text-decoration:none;letter-spacing:0.3px;">${label}</a>
  </div>`;
}

const BANNER_URL = 'https://i.ibb.co/RpYqxnMK/tfc-banner-2.png';

function emailBase(content, preheader = '') {
  return `<!DOCTYPE html><html><head><meta charset="UTF-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
  <title>${BRAND_NAME}</title></head>
  <body style="margin:0;padding:0;background:#f0f0f0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;">
  ${preheader ? `<div style="display:none;max-height:0;overflow:hidden;">${preheader}</div>` : ''}
  <table width="100%" cellpadding="0" cellspacing="0"><tr><td align="center" style="padding:32px 16px;">
  <table width="600" cellpadding="0" cellspacing="0" style="max-width:600px;width:100%;border-radius:16px;overflow:hidden;box-shadow:0 4px 24px rgba(0,0,0,0.10);">
    <tr><td style="padding:0;line-height:0;">
      <img src="${BANNER_URL}" alt="${BRAND_NAME}" width="600" style="width:100%;max-width:600px;display:block;border-radius:16px 16px 0 0;" />
    </td></tr>
    <tr><td style="background:#ffffff;padding:32px 36px;">
      ${content}
      <div style="margin-top:32px;padding-top:20px;border-top:1px solid #f0f0f0;font-size:11px;color:#aaa;text-align:center;">
        © ${new Date().getFullYear()} ${BRAND_NAME} · All rights reserved
      </div>
    </td></tr>
    <tr><td style="background:#111;padding:16px 32px;text-align:center;border-radius:0 0 16px 16px;">
      <div style="font-size:11px;color:#666;">Powered by <span style="color:#fff;font-weight:600;">Antortiq</span></div>
    </td></tr>
  </table>
  </td></tr></table></body></html>`;
}

// Batch-fetch product images via GraphQL. Returns map: product_id -> image_url
async function fetchProductImages(productIds) {
  const ids = [...new Set(productIds.filter(Boolean))];
  if (!ids.length) return {};
  try {
    const gqlIds = ids.map(id => `"gid://shopify/Product/${id}"`).join(',');
    const data = await shopifyGQL(`{ nodes(ids:[${gqlIds}]){ ... on Product { id featuredImage { url } } } }`);
    const map = {};
    for (const node of (data?.data?.nodes || [])) {
      if (node?.id && node.featuredImage?.url) {
        const numId = node.id.replace('gid://shopify/Product/', '');
        map[numId] = node.featuredImage.url;
      }
    }
    return map;
  } catch { return {}; }
}

function orderItemsBlock(lineItems, totalPrice, imageMap = {}, { subtotal, discount, shipping, paid, outstanding } = {}) {
  if (!lineItems || !lineItems.length) return '';
  const fmt = n => `₹${parseFloat(n||0).toLocaleString('en-IN')}`;
  const rows = lineItems.map(li => {
    const img = imageMap[String(li.product_id || '')];
    const imgCell = img
      ? `<td style="padding:10px 12px 10px 0;border-bottom:1px solid #f0f0f0;width:56px;vertical-align:middle;">
           <img src="${img}" width="52" height="52" style="border-radius:8px;object-fit:cover;display:block;" />
         </td>`
      : `<td style="padding:10px 12px 10px 0;border-bottom:1px solid #f0f0f0;width:56px;vertical-align:middle;">
           <div style="width:52px;height:52px;background:#f5f5f5;border-radius:8px;"></div>
         </td>`;
    const size = li.variant_title && li.variant_title !== 'Default Title' ? li.variant_title : '';
    const lineTotal = parseFloat(li.price || 0) * (li.quantity || 1);
    return `<tr>
      ${imgCell}
      <td style="padding:10px 0;border-bottom:1px solid #f0f0f0;vertical-align:middle;">
        <div style="font-size:13px;font-weight:600;color:#111;">${li.title}</div>
        ${size ? `<div style="font-size:12px;color:#888;margin-top:2px;">Size: ${size}</div>` : ''}
        <div style="font-size:12px;color:#aaa;margin-top:1px;">Qty: ${li.quantity}</div>
      </td>
      <td style="padding:10px 0;border-bottom:1px solid #f0f0f0;font-size:13px;font-weight:700;color:#333;text-align:right;vertical-align:middle;white-space:nowrap;">${fmt(lineTotal)}</td>
    </tr>`;
  }).join('');

  const summaryRows = [];
  if (subtotal != null) summaryRows.push(`<tr><td colspan="2" style="padding:6px 0;font-size:12px;color:#666;">Subtotal</td><td style="padding:6px 0;font-size:12px;color:#666;text-align:right;">${fmt(subtotal)}</td></tr>`);
  if (discount != null && parseFloat(discount) > 0) summaryRows.push(`<tr><td colspan="2" style="padding:6px 0;font-size:12px;color:#16a34a;">Discount</td><td style="padding:6px 0;font-size:12px;color:#16a34a;text-align:right;">−${fmt(discount)}</td></tr>`);
  if (shipping != null) summaryRows.push(`<tr><td colspan="2" style="padding:6px 0;font-size:12px;color:#666;">Shipping</td><td style="padding:6px 0;font-size:12px;color:#666;text-align:right;">${parseFloat(shipping)===0?'Free':fmt(shipping)}</td></tr>`);

  const total = parseFloat(totalPrice || 0);
  const paidAmt = parseFloat(paid || 0);
  const balanceAmt = parseFloat(outstanding || 0);

  return `
    <div style="font-size:11px;font-weight:700;color:#999;text-transform:uppercase;letter-spacing:.8px;margin-bottom:8px;">Items in your order</div>
    <table width="100%" cellpadding="0" cellspacing="0" style="margin-bottom:20px;">
      ${rows}
      ${summaryRows.length ? `<tr><td colspan="3" style="padding:8px 0 0;border-top:1px solid #eee;"></td></tr>${summaryRows.join('')}` : ''}
      <tr>
        <td colspan="2" style="padding:10px 0 4px;font-size:13px;font-weight:800;color:#111;border-top:2px solid #111;">Order Total</td>
        <td style="padding:10px 0 4px;font-size:15px;font-weight:800;color:#111;text-align:right;border-top:2px solid #111;">${fmt(total)}</td>
      </tr>
      ${paidAmt > 0 ? `<tr><td colspan="2" style="padding:4px 0;font-size:12px;color:#16a34a;font-weight:600;">Paid</td><td style="padding:4px 0;font-size:12px;color:#16a34a;font-weight:600;text-align:right;">${fmt(paidAmt)}</td></tr>` : ''}
      ${balanceAmt > 0 ? `<tr><td colspan="2" style="padding:4px 0;font-size:12px;color:#dc2626;font-weight:600;">Balance Due</td><td style="padding:4px 0;font-size:12px;color:#dc2626;font-weight:600;text-align:right;">${fmt(balanceAmt)}</td></tr>` : ''}
    </table>`;
}

function customerFirstName(order) {
  return order.customer?.first_name || order.customer?.firstName || order.shipping_address?.first_name || 'there';
}

function templateOrderConfirmed(order, imageMap = {}) {
  const addr = order.shipping_address || order.billing_address || {};
  const addrLine = [addr.address1, addr.address2, addr.city, addr.province, addr.zip].filter(Boolean).join(', ');

  return emailBase(`
    <h2 style="font-size:22px;font-weight:800;color:#111;margin:0 0 4px">Order Placed Successfully! 🎉</h2>
    <p style="color:#555;font-size:14px;margin:0 0 24px">Hey ${customerFirstName(order)}, thank you for your order! We've received it and you'll get updates as it moves forward.</p>

    <div style="background:#f9f9f9;border-radius:10px;padding:16px 20px;margin-bottom:24px;">
      <div style="display:flex;justify-content:space-between;margin-bottom:8px;">
        <span style="font-size:12px;color:#888;font-weight:600;text-transform:uppercase;letter-spacing:.5px;">Order Number</span>
        <span style="font-size:14px;font-weight:800;color:#111;font-family:monospace;">${order.name}</span>
      </div>
      <div style="display:flex;justify-content:space-between;margin-bottom:8px;">
        <span style="font-size:12px;color:#888;font-weight:600;text-transform:uppercase;letter-spacing:.5px;">Date</span>
        <span style="font-size:13px;color:#555;">${new Date(order.created_at).toLocaleDateString('en-IN',{day:'2-digit',month:'long',year:'numeric',timeZone:IST_TZ})}</span>
      </div>
      <div style="display:flex;justify-content:space-between;">
        <span style="font-size:12px;color:#888;font-weight:600;text-transform:uppercase;letter-spacing:.5px;">Payment</span>
        <span style="font-size:13px;color:#555;font-weight:600;">${order.financial_status === 'paid' ? '✅ Prepaid' : '💵 Cash on Delivery'}</span>
      </div>
    </div>

    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}

    ${addrLine ? `
    <div style="background:#f9f9f9;border-radius:10px;padding:14px 18px;margin-bottom:20px;">
      <div style="font-size:12px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:.8px;margin-bottom:6px;">Delivering To</div>
      <div style="font-size:13px;color:#333;line-height:1.6;">${addr.name || ((addr.first_name||'') + ' ' + (addr.last_name||''))}<br/>${addrLine}</div>
    </div>` : ''}

    <p style="color:#888;font-size:13px;margin:0;">We'll keep you updated every step of the way. For any queries, just reply to this email.</p>
  `, `Order placed! ${order.name} is on its way 🎉`);
}

function templateShipped({ order, awb, courier, trackingUrl, imageMap = {} }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">Your order has shipped! 🚚</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, your order <strong>${order.name}</strong> is on its way.</p>
    ${awb ? `<div style="background:#f9f9f9;border-radius:8px;padding:14px 18px;margin-bottom:20px;font-size:13px;color:#444;">
      <strong>Tracking:</strong> ${awb} ${courier ? `· ${courier}` : ''}
    </div>` : ''}
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    ${trackButton(trackingUrl, awb, courier)}
  `, `Your order ${order.name} has shipped!`);
}

function templateInTransit({ order, awb, courier, trackingUrl, imageMap = {} }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">On the way! 📦</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, your order <strong>${order.name}</strong> is in transit and moving towards you.</p>
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    ${trackButton(trackingUrl, awb, courier, 'Track My Order →')}
  `, `Order ${order.name} is in transit`);
}

function templateOFD({ order, awb, courier, trackingUrl, imageMap = {} }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">Out for delivery today! 🛵</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, your order <strong>${order.name}</strong> is out for delivery. Keep your phone handy!</p>
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    ${trackButton(trackingUrl, awb, courier, 'Track My Order →')}
  `, `Your order is out for delivery today!`);
}

function templateDelivered({ order, imageMap = {} }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">Delivered! ✅</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, your order <strong>${order.name}</strong> has been delivered. We hope you love it!</p>
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    <p style="color:#555;font-size:13px;">If you have any issues, reply to this email and we'll sort it out.</p>
  `, `Your order ${order.name} has been delivered`);
}

function templatePartialCollected({ order, imageMap = {} }) {
  const paid = parseFloat(order.total_paid || 0);
  const balance = parseFloat(order.total_outstanding || 0);
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">Partial payment received 💰</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, we've received a partial payment for your order <strong>${order.name}</strong>. Please arrange the remaining balance at the time of delivery.</p>
    <div style="background:#fff8ed;border:1px solid #f59e0b;border-radius:10px;padding:16px 20px;margin-bottom:20px;">
      <div style="display:flex;justify-content:space-between;margin-bottom:8px;font-size:13px;">
        <span style="color:#92400e;font-weight:600;">Amount Received</span>
        <span style="font-weight:800;color:#15803d;">₹${paid.toLocaleString('en-IN')}</span>
      </div>
      <div style="display:flex;justify-content:space-between;font-size:13px;">
        <span style="color:#92400e;font-weight:600;">Balance Due on Delivery</span>
        <span style="font-weight:800;color:#dc2626;">₹${balance.toLocaleString('en-IN')}</span>
      </div>
    </div>
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    <p style="color:#888;font-size:13px;">Please keep the balance amount ready for the delivery agent. For any queries, reply to this email.</p>
  `, `Partial payment received for ${order.name} — balance due on delivery`);
}

function templateOrderHold({ order, whatsappUrl }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">Your order is on hold ⏸</h2>
    <p style="color:#555;font-size:14px;margin:0 0 20px">Hi ${customerFirstName(order)}, your order <strong>${order.name}</strong> has been moved to <strong>hold</strong> as we haven't received any response to our calls and confirmation texts.</p>
    <p style="color:#555;font-size:14px;margin:0 0 24px">Please confirm your order by tapping the button below — it'll open WhatsApp with a pre-filled message.</p>
    <div style="text-align:center;margin-bottom:24px;">
      <a href="${whatsappUrl}" style="display:inline-block;background:#25D366;color:#fff;font-size:14px;font-weight:700;padding:14px 28px;border-radius:8px;text-decoration:none;">✅ Confirm on WhatsApp</a>
    </div>
    <p style="color:#888;font-size:13px;">If we don't hear back, your order may be cancelled to keep things moving. For any queries, just reply to this email.</p>
  `, `Action needed — confirm your order ${order.name}`);
}

function templateOrderHoldAdmin({ order }) {
  return emailBase(`
    <h2 style="font-size:18px;font-weight:700;color:#111;margin:0 0 12px">Order moved to hold ⏸</h2>
    <p style="font-size:14px;color:#555;">Order <strong>${order.name}</strong> (${customerFirstName(order)}, ${order.email||order.contact_email||'no email'}) has been moved to <strong>hold</strong> as the customer hasn't provided any response.</p>
    <p style="font-size:14px;color:#555;margin-top:8px;">Please confirm manually or cancel the order to clear the backlog.</p>
  `, `Order ${order.name} moved to hold`);
}

function templateNDR({ order, message, imageMap = {} }) {
  return emailBase(`
    <h2 style="font-size:20px;font-weight:700;color:#111;margin:0 0 8px">We couldn't deliver your order 📦</h2>
    <p style="color:#555;font-size:14px;margin:0 0 12px">Hi ${customerFirstName(order)}, our courier partner attempted to deliver your order <strong>${order.name}</strong> but it could not be completed.</p>
    ${message ? `<div style="background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:12px 16px;margin-bottom:20px;font-size:13px;color:#dc2626;font-weight:600;">${message}</div>` : ''}
    ${orderItemsBlock(order.line_items, order.total_price, imageMap, { subtotal: order.subtotal_price, discount: order.total_discounts, shipping: order.total_shipping, paid: order.total_paid, outstanding: order.total_outstanding })}
    <p style="color:#888;font-size:13px;">We'll attempt redelivery soon. If you'd like to update your delivery address or schedule, please reply to this email as soon as possible.</p>
  `, `Delivery attempt failed for ${order.name}`);
}

function templateNDRAdmin({ order, message, city }) {
  return emailBase(`
    <h2 style="font-size:18px;font-weight:700;color:#111;margin:0 0 12px">Order flagged NDR ⚠️</h2>
    <p style="font-size:14px;color:#555;">Order <strong>${order.name}</strong> (${customerFirstName(order)}, ${order.email||order.contact_email||'no email'}) had a failed delivery attempt.</p>
    ${message ? `<p style="font-size:14px;color:#555;margin-top:8px;">Courier remark: <strong>${message}</strong>${city?` — ${city}`:''}</p>` : ''}
    <p style="font-size:14px;color:#555;margin-top:8px;">Please follow up with the customer or coordinate redelivery with the courier to avoid an RTO.</p>
  `, `Order ${order.name} flagged NDR`);
}

app.get('/admin/email-config', adminAuth, async (req, res) => {
  const cfg = await getSmtpConfig();
  res.json(cfg ? { ...cfg, pass: '••••••' } : null);
});

app.post('/admin/email-config', adminAuth, async (req, res) => {
  try {
    const { host, port, secure, user, pass, from } = req.body || {};
    const parsedPort = parseInt(port) || 587;
    const update = { host, port: parsedPort, secure: parsedPort === 465 ? true : !!secure, user, from, updated_at: new Date() };
    if (pass) update.pass = pass;
    await mdb.collection('email_config').updateOne({}, { $set: update }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/email/test', adminAuth, async (req, res) => {
  try {
    const { to, template, orderId } = req.body || {};
    let order = { name: '#TEST-001', customer: { firstName: 'Test' }, id: '0' };
    if (orderId) {
      try { const d = await shopifyREST(`/orders/${orderId}.json?fields=name,customer`); order = d.order; } catch {}
    }
    let html, subject;
    if (template === 'confirmed')  { html = templateOrderConfirmed({ ...order, line_items: order.line_items || [{ title: 'Sample Product', variant_title: 'Size M', price: '799.00', quantity: 1 }], total_price: order.total_price || '799.00' }); subject = `[TEST] Order Confirmed 🎉`; }
    else if (template === 'shipped')  { html = templateShipped({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' }); subject = `[TEST] Your order has shipped 🚚`; }
    else if (template === 'transit')  { html = templateInTransit({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' }); subject = `[TEST] Your order is in transit 📦`; }
    else if (template === 'ofd')      { html = templateOFD({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' }); subject = `[TEST] Out for delivery today 🛵`; }
    else if (template === 'delivered'){ html = templateDelivered({ order }); subject = `[TEST] Your order has been delivered ✅`; }
    else if (template === 'partial_collected'){ html = templatePartialCollected({ order: { ...order, total_paid: 99, total_outstanding: 1350, line_items: order.line_items || [{ title: 'Sample Product', variant_title: 'Size M', price: 1449, quantity: 1 }], total_price: 1449 } }); subject = `[TEST] Partial payment received 💰`; }
    else if (template === 'hold')     { html = templateOrderHold({ order, whatsappUrl: `https://wa.me/?text=${encodeURIComponent(`I confirm my order ${order.name}`)}` }); subject = `[TEST] Action needed — confirm your order`; }
    else if (template === 'hold_admin'){ html = templateOrderHoldAdmin({ order: { ...order, email: 'test@example.com' } }); subject = `[TEST] Order moved to hold`; }
    else if (template === 'ndr')      { html = templateNDR({ order, message: 'CONSIGNEE REFUSED TO ACCEPT' }); subject = `[TEST] Delivery attempt failed for ${order.name}`; }
    else if (template === 'ndr_admin'){ html = templateNDRAdmin({ order: { ...order, email: 'test@example.com' }, message: 'CONSIGNEE REFUSED TO ACCEPT', city: 'Pehowa, Kurukshetra, Haryana' }); subject = `[TEST] Order ${order.name} flagged NDR`; }
    else                              { html = templateDelivered({ order }); subject = `[TEST] ${BRAND_NAME} Email Preview`; }
    const r = await sendEmail({ to, subject, html });
    if (r?.skipped) return res.status(400).json({ error: r.reason });
    if (r?.rejected?.length) return res.status(502).json({ error: `Mail server rejected: ${r.rejected.join(', ')}` });
    res.json({ ok: true, messageId: r?.messageId, accepted: r?.accepted, response: r?.response });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/email/preview', (req, res) => {
  const t = req.query.template || 'confirmed';
  const order = { name: '#TEST-001', customer: { firstName: 'Test' }, id: '0', line_items: [{ title: 'Sample Product', variant_title: 'Size M', price: '799.00', quantity: 1 }], total_price: '799.00' };
  let html;
  if (t === 'confirmed') html = templateOrderConfirmed(order);
  else if (t === 'shipped') html = templateShipped({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' });
  else if (t === 'transit') html = templateInTransit({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' });
  else if (t === 'ofd') html = templateOFD({ order, awb: 'TESTAWB123', courier: 'Delhivery', trackingUrl: '' });
  else if (t === 'hold') html = templateOrderHold({ order, whatsappUrl: `https://wa.me/?text=${encodeURIComponent(`I confirm my order ${order.name}`)}` });
  else if (t === 'hold_admin') html = templateOrderHoldAdmin({ order: { ...order, email: 'test@example.com' } });
  else if (t === 'ndr') html = templateNDR({ order, message: 'CONSIGNEE REFUSED TO ACCEPT' });
  else if (t === 'ndr_admin') html = templateNDRAdmin({ order: { ...order, email: 'test@example.com' }, message: 'CONSIGNEE REFUSED TO ACCEPT', city: 'Pehowa, Kurukshetra, Haryana' });
  else html = templateDelivered({ order });
  res.setHeader('Content-Type', 'text/html');
  res.send(html);
});

app.get('/admin/email-logs', adminAuth, async (req, res) => {
  const logs = await mdb.collection('email_log').find({}).sort({ sent_at: -1 }).limit(100).toArray();
  res.json(logs);
});

// ─── Shipping ─────────────────────────────────────────────────────────────────
app.get('/admin/shipping-creds', adminAuth, async (req, res) => {
  const creds = await mdb.collection('shipping_creds').find({}, { projection: { _id: 0, credentials: 0 } }).toArray();
  res.json(creds);
});

app.post('/admin/shipping-creds', adminAuth, async (req, res) => {
  try {
    const { partner, credentials } = req.body || {};
    if (!partner || !credentials) return res.status(400).json({ error: 'partner and credentials required' });
    await mdb.collection('shipping_creds').updateOne({ partner }, { $set: { partner, credentials: JSON.stringify(credentials), updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.delete('/admin/shipping-creds/:partner', adminAuth, async (req, res) => {
  await mdb.collection('shipping_creds').deleteOne({ partner: req.params.partner });
  res.json({ ok: true });
});

// ShipMozo — base: https://shipping-api.com, auth via public-key + private-key
// headers. Returns HTTP 200 even on business failures (result:"0"), so every
// call here checks the parsed body, never just r.ok.
const smSafeJson = async (p) => { const r = await p; const t = await r.text(); try { return { ok: r.ok, data: JSON.parse(t) }; } catch { return { ok: false, data: null, raw: t.slice(0, 400) }; } };

async function shipmozoRateCalculator(smHeaders, { pickupPincode, deliveryPincode, paymentType, codAmount, orderAmount, weightGrams, length, breadth, height }) {
  if (!pickupPincode || !deliveryPincode) return { error: 'No pickup/delivery pincode available for a rate check.' };
  const rc = await smSafeJson(fetch('https://shipping-api.com/app/api/v1/rate-calculator', {
    method: 'POST', headers: smHeaders, body: JSON.stringify({
      pickup_pincode: String(pickupPincode), delivery_pincode: String(deliveryPincode),
      payment_type: paymentType || 'PREPAID', shipment_type: 'FORWARD',
      order_amount: orderAmount || 500, type_of_package: 'SPS', rov_type: 'ROV_OWNER',
      ...(paymentType === 'COD' ? { cod_amount: String(codAmount || 0) } : {}),
      weight: weightGrams, dimensions: [{ no_of_box: '1', length: String(length), width: String(breadth), height: String(height) }],
    }),
  }));
  const couriers = rc.data?.data || (Array.isArray(rc.data) ? rc.data : []);
  if (!Array.isArray(couriers) || !couriers.length) {
    return { error: rc.data?.message || rc.data?.data?.error || 'No courier serviceable on this pickup→delivery pincode lane.' };
  }
  return { couriers };
}

// Assigns a specific courier_id to an already-pushed order, then pulls the
// AWB back from get-order-detail.
async function shipmozoAssignCourierId(smHeaders, smOrderId, courierId, fallbackName) {
  const assign = await smSafeJson(fetch('https://shipping-api.com/app/api/v1/assign-courier', {
    method: 'POST', headers: smHeaders, body: JSON.stringify({ order_id: smOrderId, courier_id: parseInt(courierId, 10) }),
  }));
  if (assign.data?.result !== '1') {
    return { error: assign.data?.message || assign.data?.data?.error || 'Courier assignment failed.' };
  }
  const od = await smSafeJson(fetch(`https://shipping-api.com/app/api/v1/get-order-detail/${smOrderId}`, { headers: smHeaders }));
  const sd = od.data?.data?.shipping_details || od.data?.shipping_details || {};
  const awb = sd.awb_number || assign.data?.data?.awb_number || assign.data?.awb_number;
  const courier = sd.courier_company || fallbackName;
  if (awb) return { awb, courier };
  return { error: 'Courier assigned but AWB not yet available on get-order-detail — check ShipMozo panel.' };
}

// ShipMozo's own panel-side Auto Assign rule can fail to match a shipment
// ("Courier rule not matched") even when couriers ARE genuinely serviceable —
// fall back to rate-calculator (cheapest) + assign-courier instead of failing
// the whole shipment.
async function shipmozoManualAssign(smHeaders, smOrderId, opts) {
  const rc = await shipmozoRateCalculator(smHeaders, opts);
  if (rc.error) return { error: rc.error };
  const cheapest = rc.couriers.slice().sort((a, b) => parseFloat(a.total_charges || 1e9) - parseFloat(b.total_charges || 1e9))[0];
  return shipmozoAssignCourierId(smHeaders, smOrderId, cheapest.id, cheapest.name);
}

// Vendor creds only store a warehouse_id, not its pincode — look it up from
// ShipMozo's own warehouse list when there's no directly-saved pincode.
async function shipmozoPickupPincode(smHeaders, creds) {
  let pickupPincode = creds.return_pincode || creds.pickup_pincode;
  if (!pickupPincode && creds.warehouse_id) {
    const whRes = await smSafeJson(fetch('https://shipping-api.com/app/api/v1/get-warehouses', { headers: smHeaders }));
    const whList = whRes.data?.data || (Array.isArray(whRes.data) ? whRes.data : []);
    const match = Array.isArray(whList) ? whList.find(w => String(w.id) === String(creds.warehouse_id)) : null;
    pickupPincode = match?.pin_code || match?.pincode;
  }
  return pickupPincode;
}

async function getShippingCreds(partner) {
  const row = await mdb.collection('shipping_creds').findOne({ partner });
  if (!row) throw new Error(`${partner} not connected. Go to Settings → Shipping.`);
  return JSON.parse(row.credentials);
}

async function createShipment({ partner, orderId, delivery, pickup, items, weight = 0.5, length = 15, breadth = 12, height = 8, cod = false, codAmt = 0, shipMode = 'Surface', warehouseId = '', warehouseName = '' }) {
  const creds = await getShippingCreds(partner);

  if (partner === 'shiprocket') {
    const authRes = await fetch('https://apiv2.shiprocket.in/v1/external/auth/login', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: creds.email, password: creds.password }),
    }).then(r => r.json());
    if (!authRes.token) throw new Error('Shiprocket auth failed.');
    const payload = {
      order_id: orderId, order_date: new Date().toISOString(),
      pickup_location: warehouseName || creds.pickup_location || 'Primary',
      billing_customer_name: delivery.name?.split(' ')[0] || 'Customer',
      billing_last_name: delivery.name?.split(' ').slice(1).join(' ') || '',
      billing_address: delivery.address1 || '', billing_address_2: delivery.address2 || '',
      billing_city: delivery.city || '', billing_pincode: String(delivery.zip || ''),
      billing_state: delivery.state || '', billing_country: 'India',
      billing_email: delivery.email || '', billing_phone: (delivery.phone || '').replace(/\D/g, '').slice(-10),
      shipping_is_billing: true,
      order_items: items.map(it => ({ name: it.title, sku: it.sku || it.id || it.title.slice(0, 40), units: it.quantity, selling_price: it.price || 0 })),
      payment_method: cod ? 'COD' : 'Prepaid',
      sub_total: items.reduce((s, it) => s + it.price * it.quantity, 0),
      length, breadth, height, weight,
    };
    const srRes = await fetch('https://apiv2.shiprocket.in/v1/external/orders/create/adhoc', {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${authRes.token}` },
      body: JSON.stringify(payload),
    }).then(r => r.json());
    if (srRes.status_code === 1) return { awb: srRes.awb_code, courier: 'shiprocket' };
    throw new Error(srRes.message || JSON.stringify(srRes));

  } else if (partner === 'delhivery') {
    const orderDateStr = new Date().toISOString().replace('T', ' ').replace(/\.\d+Z$/, '');
    const custPhone = (delivery.phone || '').replace(/\D/g, '').slice(-10) || '9999999999';
    const shipData = {
      pickup_location: { name: warehouseName || creds.pickup_location || 'Primary' },
      shipments: [{
        name: delivery.name || 'Customer',
        add: delivery.address1 || '',
        add2: delivery.address2 || '',
        pin: String(delivery.zip || ''),
        city: delivery.city || '',
        state: delivery.state || '',
        country: 'India',
        phone: custPhone,
        order: orderId,
        payment_mode: cod ? 'COD' : 'Pre-paid',
        return_pin: String(creds.return_pincode || ''),
        return_city: creds.return_city || '',
        return_phone: creds.return_phone || '',
        return_name: creds.company_name || 'Warehouse',
        return_add: creds.return_address || '',
        return_state: creds.return_state || '',
        return_country: 'India',
        products_desc: items.map(it => it.title).join(', ').slice(0, 250),
        hsn_code: '',
        cod_amount: cod ? String(codAmt) : '',
        order_date: orderDateStr,
        total_amount: items.reduce((s, it) => s + it.price * it.quantity, 0),
        seller_inv: orderId,
        quantity: String(items.reduce((s, it) => s + it.quantity, 0) || 1),
        shipment_length: String(length),
        shipment_width: String(breadth),
        shipment_height: String(height),
        weight: String(Math.round(parseFloat(weight) * 1000)),
        shipping_mode: shipMode === 'Express' ? 'Express' : 'Surface',
        seller_name: creds.company_name || 'Warehouse',
        seller_add: creds.return_address || '',
        seller_city: creds.return_city || '',
        seller_state: creds.return_state || '',
        seller_pin: String(creds.return_pincode || ''),
        seller_country: 'India',
      }],
    };
    const dlBody = new URLSearchParams();
    dlBody.append('format', 'json');
    dlBody.append('data', JSON.stringify(shipData));
    const dlRes = await fetch('https://track.delhivery.com/api/cmu/create.json', {
      method: 'POST',
      headers: { 'Authorization': `Token ${creds.api_token}`, 'Content-Type': 'application/x-www-form-urlencoded' },
      body: dlBody.toString(),
    }).then(r => r.json());
    if (dlRes.packages?.[0]?.waybill) return { awb: dlRes.packages[0].waybill, courier: 'delhivery' };
    throw new Error(dlRes.packages?.[0]?.remarks || dlRes.rmk || JSON.stringify(dlRes));

  } else if (partner === 'shipmozo') {
    const smPublicKey  = creds.public_key  || '';
    const smPrivateKey = creds.private_key || creds.api_key || '';
    if (!smPublicKey || !smPrivateKey) throw new Error('ShipMozo public and private keys required. Go to Shipping Settings.');
    const smHeaders = { 'Content-Type': 'application/json', 'public-key': smPublicKey, 'private-key': smPrivateKey };
    const weightGrams = Math.round(parseFloat(weight) * 1000);

    const smPayload = {
      order_id: orderId, order_date: new Date().toISOString().slice(0, 10),
      consignee_name: delivery.name || 'Customer',
      consignee_phone: (delivery.phone || '').replace(/\D/g, '').slice(-10),
      consignee_email: delivery.email || '',
      consignee_address_line_one: delivery.address1 || '',
      consignee_address_line_two: delivery.address2 || '',
      consignee_pin_code: String(delivery.zip || ''),
      consignee_city: delivery.city || '',
      consignee_state: delivery.state || '',
      // ShipMozo's push-order API requires product_detail as an ARRAY of
      // objects, not a joined free-text string.
      product_detail: items.map(it => ({
        name: it.title, sku_number: (it.sku || String(it.id || '')).slice(0, 40) || (it.title || '').slice(0, 40),
        quantity: it.quantity || 1, unit_price: parseFloat(it.price || 0) || 1,
      })),
      payment_type: cod ? 'COD' : 'PREPAID',
      cod_amount: cod ? String(codAmt) : '0',
      weight: String(weightGrams), length: String(length), width: String(breadth), height: String(height),
      type_of_package: 'SPS',
      ...(warehouseId || creds.warehouse_id ? { warehouse_id: warehouseId || creds.warehouse_id } : {}),
    };

    const pushResult = await smSafeJson(fetch('https://shipping-api.com/app/api/v1/push-order', {
      method: 'POST', headers: smHeaders, body: JSON.stringify(smPayload),
    }));
    if (!pushResult.data) throw new Error(`ShipMozo returned non-JSON: ${pushResult.raw}`);
    const smOrderId = pushResult.data?.order_id || pushResult.data?.data?.order_id;
    if (!smOrderId) throw new Error(pushResult.data?.message || pushResult.data?.data?.error || JSON.stringify(pushResult.data));

    const assignResult = await smSafeJson(fetch('https://shipping-api.com/app/api/v1/auto-assign-order', {
      method: 'POST', headers: smHeaders, body: JSON.stringify({ order_id: smOrderId }),
    }));
    const awbNum = assignResult.data?.awb_number || assignResult.data?.data?.awb_number
      || pushResult.data?.awb_number || pushResult.data?.data?.awb_number;
    const smCourierName = assignResult.data?.courier_company || assignResult.data?.data?.courier_company
      || assignResult.data?.courier_company_service || assignResult.data?.data?.courier_company_service || '';
    if (awbNum) return { awb: awbNum, courier: smCourierName || 'shipmozo' };

    // Auto-assign depends on a panel-side rule actually matching this order —
    // fall back to rate-calculator + assign-courier (cheapest) instead of
    // failing the whole shipment.
    const manual = await shipmozoManualAssign(smHeaders, smOrderId, {
      pickupPincode: await shipmozoPickupPincode(smHeaders, creds),
      deliveryPincode: delivery.zip,
      paymentType: cod ? 'COD' : 'PREPAID',
      codAmount: codAmt, orderAmount: items.reduce((s, it) => s + (it.price || 0) * (it.quantity || 1), 0),
      weightGrams, length, breadth, height,
    });
    if (manual.awb) return { awb: manual.awb, courier: manual.courier || 'shipmozo' };
    const smMsg = assignResult.data?.message || pushResult.data?.message || '';
    throw new Error(`ShipMozo order pushed (ID: ${smOrderId}) but AWB not yet assigned. ${smMsg}. Manual fallback: ${manual.error || 'failed'}.`);
  }
  throw new Error('Unsupported partner: ' + partner);
}

app.post('/admin/orders/:id/create-shipment', adminAuth, async (req, res) => {
  try {
    const { partner, weight, length, breadth, height, shipMode, warehouseId, warehouseName } = req.body || {};
    if (!partner) return res.status(400).json({ error: 'partner required' });
    const { order } = await shopifyREST(`/orders/${req.params.id}.json`);
    const delivery = order.shipping_address || order.billing_address || {};
    delivery.phone = delivery.phone || order.phone || '';
    const result = await createShipment({
      partner, orderId: order.name,
      delivery, items: order.line_items || [],
      weight: parseFloat(weight) || 0.5,
      length: parseFloat(length) || 15,
      breadth: parseFloat(breadth) || 12,
      height: parseFloat(height) || 8,
      cod: order.financial_status === 'pending',
      codAmt: parseFloat(order.total_price) || 0,
      shipMode: shipMode || 'Surface',
      warehouseId, warehouseName,
    });
    await OS.upsert(req.params.id, { stage: 'pickup', awb: result.awb, courier: result.courier, updated_at: new Date().toISOString() });
    auditLog('admin', 'create_shipment', req.params.id, result);
    res.json({ ok: true, awb: result.awb, courier: result.courier });
  } catch (e) { console.error('create-shipment:', e.message); res.status(500).json({ error: e.message }); }
});

app.post('/staff/orders/:id/create-shipment', staffAuth, async (req, res) => {
  try {
    const { partner, weight, length, breadth, height, shipMode, warehouseId, warehouseName } = req.body || {};
    if (!partner) return res.status(400).json({ error: 'partner required' });
    const { order } = await shopifyREST(`/orders/${req.params.id}.json`);
    const delivery = order.shipping_address || order.billing_address || {};
    delivery.phone = delivery.phone || order.phone || '';
    const result = await createShipment({
      partner, orderId: order.name,
      delivery, items: order.line_items || [],
      weight: parseFloat(weight) || 0.5, length: parseFloat(length) || 15,
      breadth: parseFloat(breadth) || 12, height: parseFloat(height) || 8,
      cod: order.financial_status === 'pending',
      codAmt: parseFloat(order.total_price) || 0,
      shipMode: shipMode || 'Surface', warehouseId, warehouseName,
    });
    await OS.upsert(req.params.id, { stage: 'pickup', awb: result.awb, courier: result.courier, updated_at: new Date().toISOString() });
    auditLog('staff:' + req.staffUsername, 'create_shipment', req.params.id, result);
    res.json({ ok: true, awb: result.awb, courier: result.courier });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Bulk Shipping ─────────────────────────────────────────────────────────
// Select many pending orders, check real courier coverage across Shiprocket
// + Delhivery at once, then either rank a priority list (classic) or build
// it interactively from actual availability (coverage-first) — mirrors the
// CROSCROW marketplace panel's bulk-ship tool, adapted for a single-store
// shop (no per-vendor split: a "shipment" here is simply the whole order).
const KNOWN_COURIERS = ['Delhivery', 'Delhivery Surface', 'Delhivery Express', 'Bluedart', 'Ekart', 'Xpressbees', 'Shadowfax', 'DTDC', 'Ecom Express', 'India Post', 'Amazon Shipping'];
const PARTNER_LABEL = { shiprocket: 'Shiprocket', delhivery: 'Delhivery', shipmozo: 'ShipMozo' };

function courierMatchesPriority(optionName, priorityName) {
  const a = (optionName || '').toLowerCase();
  const b = (priorityName || '').toLowerCase();
  if (!a || !b) return false;
  if (b === 'delhivery surface') return a.includes('delhivery') && a.includes('surface');
  if (b === 'delhivery express') return a.includes('delhivery') && (a.includes('express') || a.includes('air'));
  return a.includes(b) || b.includes(a);
}

// Some aggregators expose the same physical courier as several rate-card
// entries, one per weight bracket ("Delhivery Air 0.5KG", "...2KG"). Collapse
// each distinct courier identity down to whichever bracket actually fits.
function dedupeByWeightBracket(options, requestedWeightKg) {
  const groups = new Map();
  const standalone = [];
  for (const o of options) {
    const m = (o.courier_name || '').match(/(\d+(?:\.\d+)?)\s*kg/i);
    const bracketKg = m ? parseFloat(m[1]) : null;
    if (bracketKg == null) { standalone.push({ ...o, bracketKg: null }); continue; }
    const base = (o.courier_name || '').replace(/\s*\d+(?:\.\d+)?\s*kg\b/i, '').trim();
    const key = o.partner + '|' + base;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push({ option: o, bracketKg });
  }
  const result = [...standalone];
  for (const entries of groups.values()) {
    if (entries.length === 1) { result.push({ ...entries[0].option, bracketKg: entries[0].bracketKg }); continue; }
    const fitting = entries.filter(e => e.bracketKg >= requestedWeightKg).sort((a, b) => a.bracketKg - b.bracketKg);
    const best = fitting[0] || entries.slice().sort((a, b) => b.bracketKg - a.bracketKg)[0];
    result.push({ ...best.option, bracketKg: best.bracketKg });
  }
  return result;
}
function bracketFitsWeight(bracketKg, requestedWeightKg) {
  if (bracketKg == null) return true;
  return bracketKg <= Math.max(requestedWeightKg * 2, requestedWeightKg + 0.5);
}
function isAirCourierOption(o) {
  return /\bair\b/i.test(o.courier_name || '') || o.mode === 'Express';
}
function applyAirOnlyEnforcement(perOrder, airOnlyIds) {
  if (!airOnlyIds || !airOnlyIds.size) return perOrder;
  return perOrder.map(({ sid, options }) =>
    airOnlyIds.has(sid) ? { sid, options: options.filter(isAirCourierOption) } : { sid, options }
  );
}
async function runBatched(items, concurrency, fn) {
  const results = new Array(items.length);
  let i = 0;
  async function worker() {
    while (i < items.length) {
      const idx = i++;
      try { results[idx] = await fn(items[idx], idx); }
      catch (e) { results[idx] = { error: e.message }; }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker));
  return results;
}

// Rate-check for one order against one connected partner. Shiprocket's
// serviceability endpoint surfaces real coverage across many couriers at
// once; Delhivery is a direct account so it only ever offers its own two
// modes (Surface / Express).
async function rateCheckForPartner(partner, { destPin, originPin, weight, length, breadth, height, isCod, orderAmount }) {
  const creds = await getShippingCreds(partner);
  if (partner === 'delhivery') {
    const md = parseFloat(weight) || 0.5;
    const vol = (parseFloat(length) || 15) * (parseFloat(breadth) || 12) * (parseFloat(height) || 8) / 5000;
    const chargeable = Math.max(md, vol).toFixed(2);
    const baseUrl = `https://track.delhivery.com/api/kinko/v1/invoice/charges/.json?ss=Delivered&d_pin=${destPin}&o_pin=${originPin || creds.return_pincode || ''}&cgm=${Math.round(parseFloat(chargeable) * 1000)}&pt=Pre-paid&cod=0`;
    const headers = { Authorization: `Token ${creds.api_token}` };
    const [surfRes, exprRes] = await Promise.all([
      fetch(`${baseUrl}&md=S`, { headers }).then(r => r.json()).catch(() => null),
      fetch(`${baseUrl}&md=E`, { headers }).then(r => r.json()).catch(() => null),
    ]);
    const rates = [
      surfRes?.[0] ? { courier_name: 'Delhivery Surface', mode: 'Surface', charge: parseFloat(surfRes[0].total_amount) || 0 } : null,
      exprRes?.[0] ? { courier_name: 'Delhivery Express', mode: 'Express', charge: parseFloat(exprRes[0].total_amount) || 0 } : null,
    ].filter(Boolean);
    return rates;
  }
  if (partner === 'shiprocket') {
    const authRes = await fetch('https://apiv2.shiprocket.in/v1/external/auth/login', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: creds.email, password: creds.password }),
    }).then(r => r.json());
    if (!authRes.token) return [];
    let pickupPin = creds.pickup_pincode || originPin || '';
    if (!pickupPin) {
      const pickupList = await fetch('https://apiv2.shiprocket.in/v1/external/settings/company/pickup', {
        headers: { Authorization: `Bearer ${authRes.token}` },
      }).then(r => r.json()).catch(() => null);
      const match = (pickupList?.data?.shipping_address || []).find(a => (a.pickup_location || '').toLowerCase() === (creds.pickup_location || '').toLowerCase());
      pickupPin = match?.pin_code || '';
    }
    const qs = new URLSearchParams({
      pickup_postcode: pickupPin || '', delivery_postcode: destPin || '',
      weight: String(parseFloat(weight) || 0.5), cod: isCod ? '1' : '0',
    });
    const srRates = await fetch(`https://apiv2.shiprocket.in/v1/external/courier/serviceability/?${qs.toString()}`, {
      headers: { Authorization: `Bearer ${authRes.token}` },
    }).then(r => r.json());
    const couriers = srRates?.data?.available_courier_companies || [];
    return couriers.map(c => ({
      courier_id: c.courier_company_id,
      courier_name: c.courier_name,
      mode: c.air_max_weight ? 'Air' : 'Surface',
      charge: parseFloat(c.rate ?? c.freight_charge ?? c.charge_with_tax ?? 0) || 0,
    }));
  }
  if (partner === 'shipmozo') {
    const smPublicKey = creds.public_key || '';
    const smPrivateKey = creds.private_key || creds.api_key || '';
    if (!smPublicKey || !smPrivateKey) return [];
    const smHeaders = { 'Content-Type': 'application/json', 'public-key': smPublicKey, 'private-key': smPrivateKey };
    const pickupPincode = await shipmozoPickupPincode(smHeaders, creds);
    if (!pickupPincode || !destPin) return [];
    const result = await shipmozoRateCalculator(smHeaders, {
      pickupPincode, deliveryPincode: destPin,
      paymentType: isCod ? 'COD' : 'PREPAID', codAmount: isCod ? orderAmount : 0, orderAmount,
      weightGrams: Math.round((parseFloat(weight) || 0.5) * 1000), length, breadth, height,
    });
    if (result.error) return [];
    return result.couriers.map(c => ({ courier_id: c.id, courier_name: c.name, charge: parseFloat(c.total_charges) || 0 }));
  }
  return [];
}

async function gatherOrderOptions(shopifyIds, { weight, length, breadth, height }) {
  const connRows = await mdb.collection('shipping_creds').find({}, { projection: { partner: 1, _id: 0 } }).toArray();
  const connectedPartners = connRows.map(r => r.partner).filter(p => p === 'shiprocket' || p === 'delhivery' || p === 'shipmozo');
  if (!connectedPartners.length) { const e = new Error('No shipping partner connected.'); e.status = 400; throw e; }

  const orders = await mdb.collection('orders').find(
    { shopify_id: { $in: shopifyIds.map(String) } },
    { projection: { shopify_id: 1, shipping_address: 1, financial_status: 1, total_price: 1, _id: 0 } }
  ).toArray();
  const orderMap = Object.fromEntries(orders.map(o => [o.shopify_id, o]));

  const rateCheck = async (sid, partner, attempt = 0) => {
    const o = orderMap[sid];
    if (!o) return [];
    try {
      return await rateCheckForPartner(partner, {
        destPin: o.shipping_address?.zip || '',
        weight, length, breadth, height,
        isCod: o.financial_status !== 'paid',
        orderAmount: parseFloat(o.total_price || 500),
      });
    } catch (e) {
      if (attempt < 1) { await new Promise(r => setTimeout(r, 400)); return rateCheck(sid, partner, attempt + 1); }
      return [];
    }
  };

  return runBatched(shopifyIds.map(String), 5, async (sid) => {
    const perPartner = await Promise.all(connectedPartners.map(async partner => {
      const rates = await rateCheck(sid, partner);
      return rates.map(r => ({ partner, courier_id: r.courier_id || null, courier_name: r.courier_name, mode: r.mode || null, charge: r.charge }));
    }));
    return { sid, options: dedupeByWeightBracket(perPartner.flat(), weight) };
  });
}

// ─── Bulk-move stale unfulfilled orders to "misc" (panel-only, never touches Shopify) ──
// Old unfulfilled orders sitting in new/confirmed/partial_collected/hold skew the
// "pending" dashboard stat and clutter the Bulk Shipping queue forever. This moves
// our own order_stage record to 'misc' (a terminal stage already excluded from both)
// — it does NOT cancel, refund, or otherwise touch the order on Shopify.
async function findStaleUnfulfilled(beforeIso) {
  const orders = await mdb.collection('orders').find({
    fulfillment_status: { $ne: 'fulfilled' },
    cancelled_at: null,
    created_at: { $lt: beforeIso },
  }, { projection: { shopify_id: 1, name: 1, created_at: 1, total_price: 1, _id: 0 } }).toArray();
  const stages = await mdb.collection('order_stage').find({}, { projection: { shopify_id: 1, stage: 1, _id: 0 } }).toArray();
  const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s.stage]));
  const PENDING_STAGES = new Set(['new', 'confirmed', 'partial_collected', 'hold']);
  return orders.filter(o => PENDING_STAGES.has(stageMap[o.shopify_id] || 'new'));
}

app.get('/admin/orders/stale-pending-preview', adminAuth, async (req, res) => {
  try {
    const before = req.query.before || '2026-11-01T00:00:00.000Z';
    const matches = await findStaleUnfulfilled(before);
    res.json({ count: matches.length, total_value: matches.reduce((s, o) => s + parseFloat(o.total_price || 0), 0), orders: matches.slice(0, 500) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/orders/bulk-move-stale-to-misc', adminAuth, async (req, res) => {
  try {
    const before = req.body?.before || '2026-11-01T00:00:00.000Z';
    const matches = await findStaleUnfulfilled(before);
    for (const o of matches) {
      await OS.upsert(o.shopify_id, { stage: 'misc', updated_at: new Date().toISOString(), misc_reason: 'stale_unfulfilled_pre_cutoff' });
    }
    auditLog('admin', 'bulk_move_stale_to_misc', before, { count: matches.length });
    res.json({ ok: true, moved: matches.length });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/orders/pending-shipment', adminAuth, async (req, res) => {
  try {
    const orders = await mdb.collection('orders').find({
      fulfillment_status: { $ne: 'fulfilled' },
      cancelled_at: null,
    }, { projection: { _id: 0 } }).sort({ created_at: -1 }).toArray();
    const stages = await mdb.collection('order_stage').find({}, { projection: { shopify_id: 1, awb: 1, stage: 1, _id: 0 } }).toArray();
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s]));
    const TERMINAL = new Set(['cancelled', 'misc', 'rto', 'hold']);

    const candidates = orders.filter(o => {
      const st = stageMap[o.shopify_id];
      if (st?.awb) return false;
      if (st?.stage && TERMINAL.has(st.stage)) return false;
      return (o.line_items || []).length > 0;
    });

    const productIds = [...new Set(candidates.flatMap(o => (o.line_items || []).map(li => li.product_id).filter(Boolean)))];
    const imageMap = {};
    await runBatched(productIds, 10, async (pid) => {
      try {
        const d = await shopifyREST(`/products/${pid}.json?fields=id,image`);
        imageMap[pid] = d.product?.image?.src || null;
      } catch {}
    });

    const result = candidates.map(o => {
      const shippingMode = o.shipping_method || 'Standard';
      const isExpress = /express/i.test(shippingMode);
      const paymentType = o.financial_status === 'paid' ? 'prepaid' : o.financial_status === 'partially_paid' ? 'partial' : 'cod';
      return {
        id: o.name, shopifyId: o.shopify_id,
        customer: o.customer ? `${o.customer.firstName || ''} ${o.customer.lastName || ''}`.trim() : 'Guest',
        date: (o.created_at || '').split('T')[0],
        paymentType, remainingCOD: paymentType === 'prepaid' ? 0 : o.total_outstanding || 0,
        currency: 'INR', shippingMode, isExpress,
        items: (o.line_items || []).map(li => ({
          id: li.id, title: li.title, variant: li.variant_title || '', sku: li.sku || '',
          quantity: li.quantity, price: li.price, image: imageMap[li.product_id] || null,
        })),
        shippingAddress: o.shipping_address ? {
          name: o.shipping_address.name || '', phone: o.shipping_address.phone || '',
          line1: o.shipping_address.address1 || '', line2: o.shipping_address.address2 || '',
          city: o.shipping_address.city || '', state: o.shipping_address.province || '',
          zip: o.shipping_address.zip || '', country: o.shipping_address.country || '',
        } : null,
      };
    });
    res.json({ orders: result, total: result.length });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/bulk-ship/known-couriers', adminAuth, (req, res) => {
  res.json({ couriers: KNOWN_COURIERS });
});

app.post('/admin/bulk-ship/coverage', adminAuth, async (req, res) => {
  try {
    const { shopify_ids, weight = 0.5, length = 15, breadth = 12, height = 8, air_only_ids } = req.body || {};
    if (!Array.isArray(shopify_ids) || !shopify_ids.length) return res.status(400).json({ error: 'shopify_ids required' });
    let perOrder = await gatherOrderOptions(shopify_ids, { weight, length, breadth, height });
    perOrder = applyAirOnlyEnforcement(perOrder, new Set((air_only_ids || []).map(String)));
    res.json({ options: Object.fromEntries(perOrder.map(({ sid, options }) => [sid, options])) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

app.post('/admin/bulk-ship/preview', adminAuth, async (req, res) => {
  try {
    const { shopify_ids, courier_priority, weight = 0.5, length = 15, breadth = 12, height = 8, allow_auto_assign = true, air_only_ids } = req.body || {};
    if (!Array.isArray(shopify_ids) || !shopify_ids.length) return res.status(400).json({ error: 'shopify_ids required' });
    const priorityList = (Array.isArray(courier_priority) ? courier_priority : []).filter(Boolean);
    if (!priorityList.length && !allow_auto_assign) return res.status(400).json({ error: 'Add at least one priority courier, or turn on auto-assign.' });

    let perOrder = await gatherOrderOptions(shopify_ids, { weight, length, breadth, height });
    perOrder = applyAirOnlyEnforcement(perOrder, new Set((air_only_ids || []).map(String)));

    const assignments = [], unresolved = [];
    for (const { sid, options } of perOrder) {
      if (!options.length) { unresolved.push(sid); continue; }
      let chosen = null, tier = null;
      for (let i = 0; i < priorityList.length; i++) {
        const matches = options.filter(o => courierMatchesPriority(o.courier_name, priorityList[i]) && bracketFitsWeight(o.bracketKg, weight));
        if (matches.length) { chosen = matches.slice().sort((a, b) => a.charge - b.charge)[0]; tier = i + 1; break; }
      }
      if (chosen) {
        assignments.push({ shopify_id: sid, partner: chosen.partner, tier, courier_id: chosen.courier_id, courier_name: chosen.courier_name, shipMode: chosen.mode, rate: chosen.charge, option_count: options.length });
        continue;
      }
      if (!allow_auto_assign) { unresolved.push(sid); continue; }
      const cheapest = options.slice().sort((a, b) => a.charge - b.charge)[0];
      assignments.push({ shopify_id: sid, partner: cheapest.partner, tier: 'auto', courier_id: null, courier_name: null, shipMode: null, rate: null, option_count: options.length });
    }
    res.json({ assignments, unresolved });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

app.post('/admin/bulk-ship/create', adminAuth, async (req, res) => {
  try {
    const { assignments, weight = 0.5, length = 15, breadth = 12, height = 8, shipMode = 'Surface' } = req.body || {};
    if (!Array.isArray(assignments) || !assignments.length) return res.status(400).json({ error: 'assignments required' });

    const results = await runBatched(assignments, 3, async (a) => {
      try {
        const { order } = await shopifyREST(`/orders/${a.shopify_id}.json`);
        const delivery = order.shipping_address || order.billing_address || {};
        delivery.phone = delivery.phone || order.phone || '';
        const result = await createShipment({
          partner: a.partner, orderId: order.name, delivery, items: order.line_items || [],
          weight: parseFloat(weight) || 0.5, length: parseFloat(length) || 15,
          breadth: parseFloat(breadth) || 12, height: parseFloat(height) || 8,
          cod: order.financial_status === 'pending',
          codAmt: parseFloat(order.total_price) || 0,
          shipMode: a.shipMode || shipMode,
        });
        await OS.upsert(a.shopify_id, { stage: 'pickup', awb: result.awb, courier: result.courier, updated_at: new Date().toISOString() });
        auditLog('admin', 'bulk_create_shipment', a.shopify_id, result);
        return { shopify_id: a.shopify_id, partner: a.partner, success: true, awb: result.awb, courier: result.courier, error: null };
      } catch (e) {
        return { shopify_id: a.shopify_id, partner: a.partner, success: false, awb: null, courier: a.courier_name || null, error: e.message || 'Failed' };
      }
    });
    res.json({ results });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/box-presets', adminAuth, async (req, res) => {
  const p = await mdb.collection('app_settings').findOne({ _id: 'box_presets' }, { projection: { presets: 1, _id: 0 } });
  res.json({ presets: p?.presets || [] });
});
app.put('/admin/box-presets', adminAuth, async (req, res) => {
  const { presets } = req.body || {};
  if (!Array.isArray(presets)) return res.status(400).json({ error: 'presets array required' });
  const clean = presets.filter(p => p.name && p.length > 0 && p.breadth > 0 && p.height > 0).map(p => ({
    name: String(p.name).slice(0, 40), length: parseFloat(p.length) || 1, breadth: parseFloat(p.breadth) || 1, height: parseFloat(p.height) || 1,
  }));
  await mdb.collection('app_settings').updateOne({ _id: 'box_presets' }, { $set: { presets: clean } }, { upsert: true });
  res.json({ success: true, presets: clean });
});

app.get('/admin/bulk-ship/preferences', adminAuth, async (req, res) => {
  const p = await mdb.collection('app_settings').findOne({ _id: 'bulk_ship_prefs' }, { projection: { prefs: 1, _id: 0 } });
  res.json({ preferences: p?.prefs || null });
});
app.put('/admin/bulk-ship/preferences', adminAuth, async (req, res) => {
  const { courier_priority, allow_auto_assign, weight, length, breadth, height, enforce_air_for_express } = req.body || {};
  const prefs = {
    courier_priority: Array.isArray(courier_priority) ? courier_priority.slice(0, 10).map(String) : [],
    allow_auto_assign: allow_auto_assign !== false,
    weight: parseFloat(weight) || 0.5, length: parseFloat(length) || 15, breadth: parseFloat(breadth) || 12, height: parseFloat(height) || 8,
    enforce_air_for_express: enforce_air_for_express !== false,
  };
  await mdb.collection('app_settings').updateOne({ _id: 'bulk_ship_prefs' }, { $set: { prefs } }, { upsert: true });
  res.json({ success: true, preferences: prefs });
});

// ─── Return / Exchange ────────────────────────────────────────────────────────
app.get('/admin/returns', adminAuth, async (req, res) => {
  const { status } = req.query;
  const q = status ? { status } : {};
  const rrs = await mdb.collection('return_requests').find(q).sort({ created_at: -1 }).limit(200).toArray();
  res.json(rrs);
});

app.post('/admin/returns', adminAuth, async (req, res) => {
  try {
    const body = req.body || {};
    const id = `RR-${Date.now()}`;
    const doc = { request_id: id, ...body, status: 'pending', created_at: new Date().toISOString(), updated_at: new Date().toISOString() };
    await mdb.collection('return_requests').insertOne(doc);
    res.json({ ok: true, request_id: id });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.put('/admin/returns/:id', adminAuth, async (req, res) => {
  try {
    const { status, admin_note, ...rest } = req.body || {};
    const update = { updated_at: new Date().toISOString(), ...rest };
    if (status) update.status = status;
    if (admin_note !== undefined) update.admin_note = admin_note;
    await mdb.collection('return_requests').updateOne({ request_id: req.params.id }, { $set: update });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/returns/:id/create-shipment', adminAuth, async (req, res) => {
  try {
    const { direction, partner, weight = 0.5, length = 15, breadth = 12, height = 8, shipMode = 'Surface', warehouseName = '' } = req.body || {};
    if (!direction || !partner) return res.status(400).json({ error: 'direction and partner required' });
    const rr = await mdb.collection('return_requests').findOne({ request_id: req.params.id });
    if (!rr) return res.status(404).json({ error: 'Not found' });
    const creds = await getShippingCreds(partner);
    const isReverse = direction === 'reverse';
    const suffix = Date.now().toString(36).toUpperCase().slice(-4);
    const orderId = `${rr.request_id}-${direction.toUpperCase()[0]}-${suffix}`;
    const customerAddr = { name: rr.customer_name, address1: rr.customer_address1, address2: rr.customer_address2 || '', city: rr.customer_city, state: rr.customer_state, zip: rr.customer_pincode, phone: rr.customer_phone };
    const warehouseAddr = { name: creds.company_name || 'Warehouse', address1: creds.return_address || '', city: rr.return_city || creds.return_city || '', state: creds.return_state || '', zip: creds.return_pincode || '', phone: creds.return_phone || '' };
    const pickup   = isReverse ? customerAddr : warehouseAddr;
    const delivery = isReverse ? warehouseAddr : customerAddr;
    const items = rr.items || [{ title: 'Return Item', quantity: 1, price: 0, sku: '' }];
    const result = await createShipment({ partner, orderId, delivery, pickup, items, weight, length, breadth, height, shipMode, warehouseName, creds });
    const field = isReverse ? 'reverse_shipment' : 'forward_shipment';
    await mdb.collection('return_requests').updateOne({ request_id: req.params.id }, { $set: { [field]: { awb: result.awb, courier: result.courier, partner, created_at: new Date().toISOString() }, updated_at: new Date().toISOString() } });
    res.json({ ok: true, awb: result.awb, courier: result.courier });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.delete('/admin/returns/:id/shipment/:direction', adminAuth, async (req, res) => {
  const field = req.params.direction === 'reverse' ? 'reverse_shipment' : 'forward_shipment';
  await mdb.collection('return_requests').updateOne({ request_id: req.params.id }, { $unset: { [field]: '' }, $set: { updated_at: new Date().toISOString() } });
  res.json({ ok: true });
});

app.get('/staff/returns', staffAuth, async (req, res) => {
  const rrs = await mdb.collection('return_requests').find({ status: { $in: ['approved', 'in_progress'] } }).sort({ created_at: -1 }).limit(100).toArray();
  res.json(rrs);
});

// ─── Shopify OAuth ────────────────────────────────────────────────────────────
const SCOPES = 'read_orders,write_orders,read_fulfillments,write_fulfillments,read_customers,read_products,write_products';

app.get('/install', async (req, res) => {
  const shop  = req.query.shop || SHOP_DOMAIN;
  const state = crypto.randomBytes(16).toString('hex');
  await mdb.collection('oauth_states').insertOne({ state, created_at: new Date() });
  const redirectUri = `${SERVER_URL}/shopify/callback`;
  console.log(`[install] shop=${shop} client_id=${CLIENT_ID} redirect_uri=${redirectUri}`);
  res.redirect(`https://${shop}/admin/oauth/authorize?client_id=${CLIENT_ID}&scope=${SCOPES}&redirect_uri=${encodeURIComponent(redirectUri)}&state=${state}`);
});

app.get('/shopify/callback', async (req, res) => {
  const { code, state, shop } = req.query;
  const found = await mdb.collection('oauth_states').findOneAndDelete({ state });
  if (!found) return res.status(403).send('Invalid or expired state. Please visit /install again.');
  try {
    const tokenRes = await fetch(`https://${shop}/admin/oauth/access_token`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ client_id: CLIENT_ID, client_secret: CLIENT_SEC, code }),
    }).then(r => r.json());
    if (!tokenRes.access_token) return res.status(400).send('Token exchange failed: ' + JSON.stringify(tokenRes));
    SHOPIFY_TOKEN = tokenRes.access_token;
    await mdb.collection('settings').updateOne({}, { $set: { shopify_access_token: SHOPIFY_TOKEN, shop, updated_at: new Date() } }, { upsert: true });
    console.log(`✅  Shopify connected: ${shop}`);
    res.redirect('/admin.html?connected=1');
  } catch (e) { res.status(500).send('OAuth error: ' + e.message); }
});

// ─── Webhooks ─────────────────────────────────────────────────────────────────
function verifyWebhook(req) {
  const hmac = req.headers['x-shopify-hmac-sha256'];
  if (!hmac) { console.warn('[webhook] missing hmac header'); return false; }
  if (!CLIENT_SEC) { console.warn('[webhook] SHOPIFY_CLIENT_SECRET not set — skipping verification'); return true; }
  const digest = crypto.createHmac('sha256', CLIENT_SEC).update(req.body).digest('base64');
  const ok = crypto.timingSafeEqual(Buffer.from(digest), Buffer.from(hmac));
  if (!ok) console.warn('[webhook] hmac mismatch — rejected');
  return ok;
}

app.post('/webhooks/orders/create', async (req, res) => {
  res.sendStatus(200);
  if (!verifyWebhook(req)) return;
  try {
    const order = JSON.parse(req.body);
    const sid = String(order.id);
    const initialStage = order.financial_status === 'partially_paid' ? 'partial_collected'
      : (order.fulfillment_status === 'fulfilled') ? 'ready'
      : (order.financial_status === 'paid') ? 'confirmed'
      : 'new';
    // Save to DB first — email only goes out after confirmed saved
    await Promise.all([
      ODB.upsert(order),
      OS.upsert(sid, { stage: initialStage, updated_at: new Date().toISOString() }),
    ]);
    console.log(`[orders/create] ${order.name} saved to DB`);
    const email = order.email || order.contact_email;
    if (email) {
      // Send email async after DB save — don't block the webhook response
      (async () => {
        try {
          if (!(await isStageEmailEnabled('confirmed'))) { console.log(`[orders/create] confirmed email disabled in Settings — skipping ${order.name}`); return; }
          const imageMap = await fetchProductImages((order.line_items || []).map(li => li.product_id).filter(Boolean));
          await sendEmail({ to: email, subject: `Order Placed Successfully – ${order.name} 🎉`, html: templateOrderConfirmed(order, imageMap) });
          console.log(`[orders/create] confirmation email sent to ${email}`);
        } catch(e) { console.error(`[orders/create] email failed:`, e.message); }
      })();
    } else {
      console.warn(`[orders/create] ${order.name} has no email — skipping`);
    }
    // WhatsApp order confirmation — fires immediately, branched by financial_status
    sendOrderConfirmationWA(order).catch(e => console.error('[orders/create] WA send failed:', e.message));
  } catch(e) { console.error('[orders/create] error:', e.message); }
});

app.post('/webhooks/orders/updated', async (req, res) => {
  res.sendStatus(200);
  if (!verifyWebhook(req)) return;
  try {
    const order = JSON.parse(req.body);
    const sid = String(order.id);
    // Always keep DB copy fresh — tags, address, payment status all update here
    ODB.upsert(order).catch(e => console.error('[orders/updated] DB upsert failed:', e.message));
    if (order.cancelled_at) {
      await OS.upsert(sid, { stage: 'cancelled', updated_at: new Date().toISOString() });
      return;
    }
    // Customer tapped "Confirm" on the WA COD confirm/cancel template — order was tagged accordingly.
    // Re-check financial_status now: if they've since paid the advance, send the real confirmed card;
    // otherwise ask them to pay the COD advance to lock the order in.
    const waTagsLower = (order.tags || '').split(',').map(t => t.trim().toLowerCase());
    if (waTagsLower.includes('✅ order confirmed'.toLowerCase()) || waTagsLower.includes('wa-confirmed')) {
      if (order.financial_status === 'paid' || order.financial_status === 'partially_paid') {
        sendOrderConfirmationWA(order).catch(e => console.error('[orders/updated] WA confirm send failed:', e.message));
      } else {
        // Pure COD confirmed via WA button, no advance collected — just lock the order in, no extra WA nudge.
        const current = await OS.get(sid);
        if (!current?.stage || current.stage === 'new' || current.stage === 'hold') {
          await OS.upsert(sid, { stage: 'confirmed', updated_at: new Date().toISOString() });
          console.log(`[orders/updated] ${order.name} → confirmed (WA COD confirm)`);
        }
      }
    }
    // Auto-set partial_collected if Shopify marks order as partially paid
    if (order.financial_status === 'partially_paid') {
      const current = await OS.get(sid);
      if (current?.stage !== 'partial_collected') {
        await OS.upsert(sid, { stage: 'partial_collected', updated_at: new Date().toISOString() });
        console.log(`[orders/updated] ${order.name} → partial_collected (partially_paid)`);
      }
      return;
    }
    // Auto-set confirmed if Shopify marks order as paid (prepaid orders skip manual confirmation)
    if (order.financial_status === 'paid') {
      const current = await OS.get(sid);
      if (!current?.stage || current.stage === 'new' || current.stage === 'hold') {
        await OS.upsert(sid, { stage: 'confirmed', updated_at: new Date().toISOString() });
        console.log(`[orders/updated] ${order.name} → confirmed (paid)`);
      }
    }
    // Auto-set ready if Shopify marks order as fulfilled (packed, awaiting courier pickup)
    if (order.fulfillment_status === 'fulfilled') {
      const current = await OS.get(sid);
      const advancedStages = ['pickup','transit','ofd','delivered','rto','cancelled'];
      if (!advancedStages.includes(current?.stage)) {
        await OS.upsert(sid, { stage: 'ready', updated_at: new Date().toISOString() });
        console.log(`[orders/updated] ${order.name} → ready (fulfilled)`);
      }
      return;
    }
    // Auto-map tags → stage
    const cfg = await mdb.collection('settings').findOne({}, { projection: { tag_mappings: 1 } });
    const tagMap = cfg?.tag_mappings || {};
    const tags = order.tags ? order.tags.split(',').map(t => t.trim()) : [];
    let mappedStage = null;
    for (const tag of tags) {
      if (tagMap[tag]) { mappedStage = tagMap[tag]; break; }
    }
    if (mappedStage) {
      const current = await OS.get(sid);
      if (current?.stage !== mappedStage) {
        await OS.upsert(sid, { stage: mappedStage, updated_at: new Date().toISOString() });
      }
    }
  } catch(e) { console.error('[orders/updated] error:', e.message); }
});

// ─── WhatsApp Cloud API inbound webhook (Confirm/Cancel button taps) ─────────
// Meta's handshake — set this URL + WA_CLOUD_VERIFY_TOKEN in Meta Business Manager → WhatsApp → Configuration.
app.get('/webhooks/whatsapp-cloud', (req, res) => {
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];
  if (mode === 'subscribe' && token === WA_CLOUD_VERIFY_TOKEN) return res.status(200).send(challenge);
  res.sendStatus(403);
});

app.post('/webhooks/whatsapp-cloud', async (req, res) => {
  res.sendStatus(200); // ack immediately, Meta retries on non-2xx
  try {
    const body = JSON.parse(req.body);
    const value = body?.entry?.[0]?.changes?.[0]?.value;
    const msg = value?.messages?.[0];
    if (msg) console.log(`[wa-inbound] received type=${msg.type} from=${msg.from}`);
    if (!msg) return;

    // ── Confirm/Cancel order button taps (existing flow, unchanged) ──────
    if (msg.type === 'button') {
      const buttonText = (msg.button?.text || '').trim().toLowerCase();
      const contextId = msg.context?.id; // wamid of the template message this reply is answering
      if (!contextId) return;

      const pending = await mdb.collection('wa_pending_confirm').findOne({ message_id: contextId });
      if (!pending) { console.warn('[wa-inbound] no pending confirm session for', contextId); return; }

      if (buttonText.includes('confirm')) {
        await shopifyRESTAddOrderTag(pending.shopify_id, '✅ Order Confirmed');
        await sendWAPlainText(pending.phone, `Thanks! Your order *${pending.order_name}* is confirmed ✅`);
        console.log(`[wa-inbound] ${pending.order_name} confirmed via WA button`);
      } else if (buttonText.includes('cancel')) {
        await shopifyRESTAddOrderTag(pending.shopify_id, '❌ Order Cancelled');
        await shopifyREST(`/orders/${pending.shopify_id}/cancel.json`, { method: 'POST', body: JSON.stringify({ reason: 'customer', email: false }) });
        await OS.upsert(pending.shopify_id, { stage: 'cancelled', updated_at: new Date().toISOString() });
        await sendWAPlainText(pending.phone, `Your order *${pending.order_name}* has been cancelled ❌`);
        console.log(`[wa-inbound] ${pending.order_name} cancelled via WA button`);
      }
      await mdb.collection('wa_pending_confirm').deleteOne({ message_id: contextId });
      return;
    }

    // ── Chat-support menu bot (Track Order / Return & Exchange / Talk to Human) ──
    if (msg.type === 'text' || msg.type === 'interactive') {
      const phone = normalizePhone(msg.from || '');
      if (phone.length !== 10) return;
      const contact = (value.contacts || []).find(c => c.wa_id === msg.from);
      const name = contact?.profile?.name || '';
      const listRowId = msg.interactive?.list_reply?.id;
      const text = (msg.text?.body || '').trim();

      // Ignore common auto-reply/out-of-office bounces so the bot never loops.
      if (/thank you for contacting|thanks for (reaching|contacting|messaging)|we.?ll get back|out of (office|hours)|auto.?reply/i.test(text)) return;

      // If this phone has an open ticket awaiting human reply, don't let the
      // bot re-engage — a staffer is expected to reply manually.
      const openTicket = await mdb.collection('support_tickets').findOne({ phone, status: 'open' });
      if (openTicket) return;

      const session = await waBotSessionGet(phone);

      if (listRowId === 'track') {
        await waBotSessionSet(phone, { menu: 'awaiting_track' });
        await sendWAPlainText(phone, 'Please enter your Order ID (e.g. 1234) to track it.');
        return;
      }
      if (listRowId === 'rne') {
        await waBotSessionSet(phone, { menu: 'awaiting_rne' });
        await sendWAPlainText(phone, 'Please enter your Order ID (e.g. 1234) to start a return or exchange.');
        return;
      }
      if (listRowId === 'human') {
        await waBotSessionClear(phone);
        const ticketId = await createSupportTicket({ phone, name, text: 'Customer tapped "Talk to a Human"' });
        await sendWAPlainText(phone, `🎫 Ticket *${ticketId}* created — our team will reach out to you shortly.`);
        return;
      }

      if (session?.menu === 'awaiting_track' || session?.menu === 'awaiting_rne') {
        const orderQuery = text.replace(/^#/, '');
        if (!orderQuery) { await sendWAPlainText(phone, 'Please enter a valid order ID.'); return; }
        const found = await shopifyREST(`/orders.json?name=${encodeURIComponent('#' + orderQuery)}&status=any&limit=1`).catch(() => null);
        const order = (found?.orders || [])[0];
        await waBotSessionClear(phone);
        if (!order) {
          await sendWAPlainText(phone, `We couldn't find an order matching "${orderQuery}". Please check the Order ID and try again, or tap Talk to a Human.`);
          return;
        }
        const orderSlug = encodeURIComponent(String(order.name).replace(/^#/, ''));
        if (session.menu === 'awaiting_track') {
          await sendWACtaUrl(phone, {
            body: `Order *${order.name}* — here's your live tracking:`,
            displayText: 'Track Order',
            url: `${SERVER_URL}/track?order=${orderSlug}&contact=na`,
          });
        } else {
          await sendWACtaUrl(phone, {
            body: `Order *${order.name}* — start your return or exchange here:`,
            displayText: 'Return / Exchange',
            url: `${SERVER_URL}/returns?order=${orderSlug}&contact=na`,
          });
        }
        return;
      }

      // No active session and not a recognized menu tap — show the main menu.
      await waBotSessionClear(phone);
      await waSendMainMenu(phone);
    }
  } catch (e) { console.error('[wa-inbound] error:', e.message); }
});

const _prodImgCache = new Map();
app.get('/admin/product-images', adminAuth, async (req, res) => {
  try {
    const ids = String(req.query.ids || '').split(',').map(x => x.trim()).filter(x => /^\d+$/.test(x)).slice(0, 40);
    const missing = ids.filter(id => !_prodImgCache.has(id));
    if (missing.length) {
      const got = await fetchProductImages(missing);
      missing.forEach(id => _prodImgCache.set(id, got[id] || ''));
    }
    res.json(Object.fromEntries(ids.map(id => [id, _prodImgCache.get(id) || ''])));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── P&L ─────────────────────────────────────────────────────────────────────
const PNL_GROUPS = {
  delivered: ['delivered'], rto: ['rto'], cancelled: ['cancelled'],
  inflight: ['ready', 'pickup', 'transit', 'ofd', 'ndr'],
  pending: ['new', 'confirmed', 'partial_collected', 'hold', 'misc'],
};
const pnlGroupOf = (stage) => { for (const [g, arr] of Object.entries(PNL_GROUPS)) if (arr.includes(stage)) return g; return 'pending'; };
const pnlPayOf = (fs) => { const f = (fs || '').toLowerCase(); return f === 'paid' ? 'prepaid' : f === 'partially_paid' ? 'pp' : 'cod'; };
const emptyMatrix = () => Object.fromEntries(Object.keys(PNL_GROUPS).map(g => [g, { cod: { n: 0, v: 0, u: 0 }, prepaid: { n: 0, v: 0, u: 0 }, pp: { n: 0, v: 0, u: 0 } }]));
async function pnlAggregate(fromIso, toIso, withProducts) {
  const q = { created_at: { $gte: fromIso, $lte: toIso } };
  const orders = await mdb.collection('orders').find(q, { projection: { shopify_id: 1, total_price: 1, financial_status: 1, line_items: 1, created_at: 1, cancelled_at: 1, _id: 0 } }).toArray();
  const stages = await mdb.collection('order_stage').find({ shopify_id: { $in: orders.map(o => o.shopify_id) } }, { projection: { shopify_id: 1, stage: 1, _id: 0 } }).toArray();
  const st = Object.fromEntries(stages.map(x => [x.shopify_id, x.stage]));
  const matrix = emptyMatrix(), months = {}, products = new Map();
  for (const o of orders) {
    const stage = o.cancelled_at ? 'cancelled' : (st[o.shopify_id] || 'new');
    const g = pnlGroupOf(stage), p = pnlPayOf(o.financial_status);
    const units = (o.line_items || []).reduce((a, l) => a + (l.quantity || 1), 0);
    const val = parseFloat(o.total_price || 0);
    const add = (m) => { const c = m[g][p]; c.n++; c.v += val; c.u += units; };
    add(matrix);
    const mk = istMonthStr(o.created_at);
    if (!months[mk]) months[mk] = emptyMatrix();
    add(months[mk]);
    if (withProducts) for (const l of (o.line_items || [])) {
      const e = products.get(l.title) || { title: l.title, pid: l.product_id, units: 0, revenue: 0, delivered_units: 0, delivered_revenue: 0 };
      const u = l.quantity || 1, r = (l.price || 0) * u;
      e.units += u; e.revenue += r;
      if (g === 'delivered') { e.delivered_units += u; e.delivered_revenue += r; }
      products.set(l.title, e);
    }
  }
  return { matrix, months, products: [...products.values()].sort((a, b) => b.units - a.units), orderCount: orders.length };
}
app.get('/admin/pnl-data', adminAuth, async (req, res) => {
  try {
    const { from, to } = req.query;
    if (!from || !to) return res.status(400).json({ error: 'from and to required' });
    const days = Math.round((new Date(to) - new Date(from)) / 86400000) + 1;
    const agg = await pnlAggregate(istDayStartUtc(from), istDayEndUtc(to), true);
    // trailing 6 calendar months for the trend
    const now = new Date();
    const [iy, im] = istMonthStr(now).split('-').map(Number);
    const startDay = new Date(Date.UTC(iy, im - 1 - 5, 1)).toISOString().slice(0, 10);
    const trend = await pnlAggregate(istDayStartUtc(startDay), toUtcZ(now), false);
    let ads = null, adsErr = '';
    try {
      const time = (f, t) => ({ time_range: JSON.stringify({ since: f, until: t }) });
      const [period, monthly] = await Promise.all([
        metaGet(`/${META_AD_ACCOUNT}/insights`, { fields: 'spend', ...time(from, to) }),
        metaGet(`/${META_AD_ACCOUNT}/insights`, { fields: 'spend', ...time(startDay, istDateStr(now)), time_increment: 'monthly', limit: 12 }),
      ]);
      ads = { period: parseFloat(period.data?.[0]?.spend || 0), months: Object.fromEntries((monthly.data || []).map(d => [String(d.date_start).slice(0, 7), parseFloat(d.spend || 0)])) };
    } catch (e) { adsErr = e.message; }
    res.json({ from, to, days, matrix: agg.matrix, products: agg.products, orderCount: agg.orderCount, trend: trend.months, ads, adsErr });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
const PNL_DEFAULTS = { gst_pct: 5, default_cost: '', ship_fwd: '', ship_rto: '', cod_fee_pct: '', gateway_pct: 2, packaging: '', rto_damage_pct: 10, ads_mode: 'meta', manual_ads: '', product_costs: {}, overheads: [], basis: 'expected', prorate_overheads: true };
app.get('/admin/pnl-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { pnl_settings: 1, _id: 0 } });
  res.json({ ...PNL_DEFAULTS, ...(doc?.pnl_settings || {}) });
});
app.post('/admin/pnl-settings', adminAuth, async (req, res) => {
  try {
    const b = req.body || {};
    const num = (v) => (v === '' || v == null || isNaN(+v)) ? '' : +v;
    const clean = {
      gst_pct: num(b.gst_pct), default_cost: num(b.default_cost), ship_fwd: num(b.ship_fwd), ship_rto: num(b.ship_rto), cod_fee_pct: num(b.cod_fee_pct),
      gateway_pct: num(b.gateway_pct), packaging: num(b.packaging), rto_damage_pct: num(b.rto_damage_pct), manual_ads: num(b.manual_ads),
      ads_mode: b.ads_mode === 'manual' ? 'manual' : 'meta', prorate_overheads: b.prorate_overheads !== false, basis: ['delivered', 'expected'].includes(b.basis) ? b.basis : 'expected',
      product_costs: Object.fromEntries(Object.entries(b.product_costs || {}).filter(([, v]) => v !== '' && !isNaN(+v)).map(([k, v]) => [k, +v])),
      overheads: (b.overheads || []).slice(0, 40).map(o => ({ name: String(o.name || '').slice(0, 60), amount: num(o.amount) })),
    };
    await mdb.collection('settings').updateOne({}, { $set: { pnl_settings: clean, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/pnl-snapshots', adminAuth, async (req, res) => {
  res.json(await mdb.collection('pnl_snapshots').find({}).sort({ created_at: -1 }).limit(60).toArray());
});
app.post('/admin/pnl-snapshots', adminAuth, async (req, res) => {
  try {
    const b = req.body || {};
    const doc = { label: String(b.label || '').slice(0, 80), from: b.from, to: b.to, basis: b.basis, summary: b.summary || {}, inputs: b.inputs || {}, created_at: new Date() };
    const r = await mdb.collection('pnl_snapshots').insertOne(doc);
    res.json({ ok: true, id: r.insertedId });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/admin/pnl-snapshots/:id', adminAuth, async (req, res) => {
  try { await mdb.collection('pnl_snapshots').deleteOne({ _id: new ObjectId(req.params.id) }); res.json({ ok: true }); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Meta Ads insights (system-user token with ads_read) ─────────────────────
const META_API = 'https://graph.facebook.com/v21.0';
const META_TOKEN = process.env.META_ACCESS_TOKEN || WA_CLOUD_TOKEN;
const META_AD_ACCOUNT = process.env.META_AD_ACCOUNT_ID || 'act_1059841430547889';
async function metaGet(pathname, params = {}) {
  const qs = new URLSearchParams(params).toString();
  const r = await fetch(`${META_API}${pathname}?${qs}`, { headers: { Authorization: `Bearer ${META_TOKEN}` } });
  const d = await r.json();
  if (d.error) throw new Error(`Meta API: ${d.error.message}`);
  return d;
}
function metaRow(item = {}) {
  const act = (t) => parseFloat((item.actions || []).find(a => a.action_type === t)?.value || 0);
  const val = (t) => parseFloat((item.action_values || []).find(a => a.action_type === t)?.value || 0);
  const purchases = act('purchase') || act('omni_purchase') || act('offsite_conversion.fb_pixel_purchase');
  const revenue = val('purchase') || val('omni_purchase') || val('offsite_conversion.fb_pixel_purchase');
  const spend = parseFloat(item.spend || 0);
  const roas = item.purchase_roas?.[0]?.value ? parseFloat(item.purchase_roas[0].value) : (spend ? revenue / spend : 0);
  return {
    spend, impressions: parseInt(item.impressions || 0), clicks: parseInt(item.clicks || 0), reach: parseInt(item.reach || 0),
    ctr: parseFloat(item.ctr || 0), cpm: parseFloat(item.cpm || 0), cpc: parseFloat(item.cpc || 0),
    purchases, revenue, roas, cpp: purchases ? spend / purchases : 0,
    lpv: act('landing_page_view'), atc: act('add_to_cart'), ic: act('initiate_checkout'),
  };
}
const _metaCache = new Map();
app.get('/admin/meta-ads/insights', adminAuth, async (req, res) => {
  try {
    const { from, to } = req.query;
    if (!from || !to) return res.status(400).json({ error: 'from and to required' });
    const key = `${from}|${to}`;
    const hit = _metaCache.get(key);
    if (hit && Date.now() - hit.t < 5 * 60 * 1000) return res.json(hit.data);
    const time = { time_range: JSON.stringify({ since: from, until: to }) };
    const f = 'spend,impressions,clicks,ctr,cpm,cpc,reach,actions,action_values,purchase_roas';
    const [overview, daily, camps, status] = await Promise.all([
      metaGet(`/${META_AD_ACCOUNT}/insights`, { fields: f, ...time }),
      metaGet(`/${META_AD_ACCOUNT}/insights`, { fields: f, ...time, time_increment: 1, limit: 400 }),
      metaGet(`/${META_AD_ACCOUNT}/insights`, { fields: `campaign_id,campaign_name,${f}`, ...time, level: 'campaign', limit: 100 }),
      metaGet(`/${META_AD_ACCOUNT}/campaigns`, { fields: 'id,effective_status', limit: 500 }).catch(() => ({ data: [] })),
    ]);
    const st = Object.fromEntries((status.data || []).map(c => [c.id, c.effective_status]));
    const data = {
      overview: metaRow(overview.data?.[0]),
      daily: (daily.data || []).map(d => ({ date: d.date_start, ...metaRow(d) })),
      campaigns: (camps.data || []).map(c => ({ id: c.campaign_id, name: c.campaign_name, status: st[c.campaign_id] || '', ...metaRow(c) })).sort((a, b) => b.spend - a.spend).slice(0, 15),
    };
    _metaCache.set(key, { t: Date.now(), data });
    res.json(data);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

async function shopifyRESTAddOrderTag(orderId, tag) {
  const { order } = await shopifyREST(`/orders/${orderId}.json?fields=id,tags`);
  const tags = (order.tags || '').split(',').map(t => t.trim()).filter(Boolean);
  if (!tags.includes(tag)) tags.push(tag);
  await shopifyREST(`/orders/${orderId}.json`, { method: 'PUT', body: JSON.stringify({ order: { id: orderId, tags: tags.join(', ') } }) });
}

app.post('/webhooks/fulfillments/create', async (req, res) => {
  res.sendStatus(200);
  if (!verifyWebhook(req)) return;
  try {
    const ful = JSON.parse(req.body);
    const sid = String(ful.order_id);
    const tracking = ful.tracking_numbers?.[0] || ful.tracking_number || '';
    const trackUrl = ful.tracking_urls?.[0] || ful.tracking_url || '';
    const courier = ful.tracking_company || '';
    // Set to 'ready' on fulfillment — ShipSagar cron advances to pickup/transit etc as courier scans happen
    const current = await OS.get(sid);
    const newStage = isStageAfter(current?.stage, 'ready') ? current.stage : 'ready';
    await OS.upsert(sid, { stage: newStage, awb: tracking, courier, tracking_url: trackUrl, updated_at: new Date().toISOString() });
    console.log(`[fulfillments/create] order=${sid} awb=${tracking} courier=${courier}`);
    if (tracking) {
      try {
        const { order } = await shopifyREST(`/orders/${sid}.json`);
        const email = order.email || order.contact_email;
        if (email && await isStageEmailEnabled('pickup')) {
          const imageMap = await fetchProductImages((order.line_items || []).map(li => li.product_id).filter(Boolean));
          await sendEmail({ to: email, subject: `Your order ${order.name} has shipped! 🚚`, html: templateShipped({ order, awb: tracking, courier, trackingUrl: trackUrl, imageMap }) });
          console.log(`[fulfillments/create] shipped email sent to ${email}`);
        } else if (email) {
          console.log(`[fulfillments/create] pickup email disabled in Settings — skipping ${order.name}`);
        }

        // Auto-register with ShipSagar for ongoing tracking — fire-and-forget,
        // never blocks fulfillment; the cron self-heals if this push fails.
        mdb.collection('settings').findOne({}, { projection: { shipsagar_auto_enabled: 1, _id: 0 } }).then(async (s) => {
          if (s?.shipsagar_auto_enabled === false) return;
          if (!shipsagarEligible(order.created_at)) return;
          const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
          if (!creds) return;
          await shipsagarPushShipment({
            awb: tracking, courierCode: toShipSagarCourierCode(courier), orderNo: order.name,
            customerName: shipsagarCustomerName(order),
            email: email || '', mobileNo: order.phone || order.customer?.phone || '',
          });
          await mdb.collection('order_stage').updateOne({ shopify_id: sid }, { $set: { shipsagar_pushed: true } });
          console.log(`[fulfillments/create] ShipSagar push registered for AWB ${tracking}`);
        }).catch(e => console.error('[fulfillments/create] ShipSagar push error:', e.message));
      } catch(e) { console.error('[fulfillments/create] email error:', e.message); }
    }
  } catch(e) { console.error('[fulfillments/create] error:', e.message); }
});

// ─── Tracking Sync ───────────────────────────────────────────────────────────

const ESHIPZ_TAG_TO_STAGE = {
  InfoReceived:    'ready',
  PickupRegistered:'confirmed',
  OutForPickup:    'confirmed',
  PickedUp:        'pickup',
  InTransit:       'transit',
  OutForDelivery:  'ofd',
  Exception:       'ofd',
  Delivered:       'delivered',
  ReturnToOrigin:  'rto',
  Return:          'rto',
  Cancelled:       'cancelled',
  NDR:             'ndr',
  Undelivered:     'ndr',
};

// Courier remarks indicating a failed delivery attempt (NDR — Non-Delivery Report)
const NDR_MESSAGE_PATTERNS = [
  /undelivered/i,
  /undeliver/i,
  /consignee\s*refused/i,
  /refus(ed|al)/i,
  /not\s*available/i,
  /address\s*(not\s*found|incorrect|incomplete)/i,
  /held\s*at\s*location/i,
  /reattempt/i,
  /\bndr\b/i,
  /customer\s*(not\s*available|unreachable)/i,
  /shipment\s*on\s*hold/i,
  /cod\s*not\s*ready/i,
];

async function scrapeEshipzStatus(trackingUrl) {
  try {
    const res = await fetch(trackingUrl, { headers: { 'User-Agent': 'Mozilla/5.0' }, signal: AbortSignal.timeout(10000) });
    const html = await res.text();
    // Extract response_data JSON embedded in the page
    const m = html.match(/var\s+response_data\s*=\s*(\[.*?\]);/s);
    if (!m) return null;
    const events = JSON.parse(m[1]);
    if (!events.length) return null;
    // Latest event is first
    const latest = events[0];
    let stage = ESHIPZ_TAG_TO_STAGE[latest.subtag] || ESHIPZ_TAG_TO_STAGE[latest.tag] || null;
    // Override with NDR if the courier remark indicates a failed delivery attempt,
    // unless the shipment has already reached a terminal stage (delivered/rto/cancelled)
    if (!['delivered', 'rto', 'cancelled'].includes(stage) && NDR_MESSAGE_PATTERNS.some(rx => rx.test(latest.message || ''))) {
      stage = 'ndr';
    }
    return { stage, tag: latest.tag, subtag: latest.subtag, message: latest.message, city: latest.city, checkpoint_time: latest.checkpoint_time };
  } catch(e) {
    return null;
  }
}

async function runTrackingSync({ manual } = {}) {
  if (!SHOPIFY_TOKEN || !SHOP_DOMAIN || SHOP_DOMAIN.startsWith('.')) return;
  if (!manual) {
    const cfg = await mdb.collection('settings').findOne({}, { projection: { eshipz_cron_enabled: 1, _id: 0 } });
    if (cfg?.eshipz_cron_enabled === false) { console.log('[tracking-sync] skipped — eShipz cron disabled in Settings'); return; }
  }
  const startedAt = new Date();
  const logLines = [];
  const log = (msg) => { console.log(`[tracking-sync] ${msg}`); logLines.push(msg); };

  log(`━━━ Sync started at ${startedAt.toISOString()} ━━━`);
  try {
    let activeStages = await mdb.collection('order_stage').find({
      stage: { $in: ['pickup', 'transit', 'ofd'] },
      tracking_url: { $exists: true, $ne: '' }
    }).toArray();

    const scopeIds = await getTrackingSyncOrderIds();
    if (scopeIds) {
      const before = activeStages.length;
      activeStages = activeStages.filter(rec => scopeIds.has(rec.shopify_id));
      log(`Sync scope limited to ${scopeIds.size} orders — ${activeStages.length}/${before} active shipments in scope`);
    }

    log(`Found ${activeStages.length} active shipments to check`);
    let checked = 0, updated = 0, skipped = 0, errors = 0;

    for (const rec of activeStages) {
      if (!rec.tracking_url?.includes('eshipz')) {
        log(`⏭  ${rec.shopify_id} | AWB: ${rec.awb||'?'} | skipped — not eShipz URL`);
        skipped++;
        continue;
      }

      checked++;
      const result = await scrapeEshipzStatus(rec.tracking_url);

      if (!result) {
        log(`❌  ${rec.shopify_id} | AWB: ${rec.awb||'?'} | scrape failed`);
        errors++;
        continue;
      }
      if (!result.stage) {
        log(`❓  ${rec.shopify_id} | AWB: ${rec.awb||'?'} | unknown tag: ${result.tag}/${result.subtag}`);
        continue;
      }

      if (result.stage === rec.stage) {
        log(`✓   ${rec.shopify_id} | AWB: ${rec.awb||'?'} | ${rec.stage} → ${result.stage} (no change) | ${result.message?.trim()} | ${result.city}`);
        continue;
      }

      log(`🔄  ${rec.shopify_id} | AWB: ${rec.awb||'?'} | ${rec.stage} → ${result.stage} | ${result.message?.trim()} | ${result.city}`);
      await OS.upsert(rec.shopify_id, { stage: result.stage, updated_at: new Date().toISOString() });
      updated++;

      const emailsSent = rec.emails_sent || [];
      const alreadyEmailed = emailsSent.includes(result.stage);

      if (alreadyEmailed) {
        log(`📧  ${rec.shopify_id} | email already sent for stage=${result.stage} — skipping`);
        continue;
      }

      try {
        const { order } = await shopifyREST(`/orders/${rec.shopify_id}.json`);
        const email = order.email || order.contact_email;
        const awb = rec.awb || '', courier = rec.courier || '', trackingUrl = rec.tracking_url || '';
        const imageMap = await fetchProductImages((order.line_items || []).map(li => li.product_id).filter(Boolean));

        const stageEmailOn = await isStageEmailEnabled(result.stage);

        if (result.stage === 'ndr') {
          // Customer email (best-effort)
          if (email && stageEmailOn) {
            await sendEmail({ to: email, subject: `Delivery attempt failed for ${order.name}`, html: templateNDR({ order, message: result.message?.trim(), imageMap }) });
            log(`📨  ${rec.shopify_id} | NDR email sent → ${email}`);
          } else if (email) {
            log(`📧  ${rec.shopify_id} | NDR email disabled in Settings — skipping`);
          }
          // Admin alert — not gated by the customer-email toggle
          const cfg = await getSmtpConfig();
          if (cfg) {
            await sendEmail({ to: cfg.from || cfg.user, subject: `Order ${order.name} flagged NDR`, html: templateNDRAdmin({ order, message: result.message?.trim(), city: result.city }) });
            log(`📨  ${rec.shopify_id} | NDR admin alert sent`);
          }
          await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $addToSet: { emails_sent: result.stage } });
          continue;
        }

        if (!email) { log(`⚠️  ${rec.shopify_id} | no customer email on file`); continue; }
        if (!stageEmailOn) { log(`📧  ${rec.shopify_id} | ${result.stage} email disabled in Settings — skipping`); continue; }
        let html, subject;
        if (result.stage === 'transit')    { html = templateInTransit({ order, awb, courier, trackingUrl, imageMap }); subject = `Your order ${order.name} is on the way 📦`; }
        else if (result.stage === 'ofd')   { html = templateOFD({ order, awb, courier, trackingUrl, imageMap }); subject = `Your order ${order.name} is out for delivery today! 🛵`; }
        else if (result.stage === 'delivered') { html = templateDelivered({ order, imageMap }); subject = `Your order ${order.name} has been delivered ✅`; }
        else if (result.stage === 'rto')   { html = templateDelivered({ order, imageMap }); subject = `Update on your order ${order.name}`; }
        if (html) {
          await sendEmail({ to: email, subject, html });
          await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $addToSet: { emails_sent: result.stage } });
          log(`📨  ${rec.shopify_id} | email sent → ${email} | subject: ${subject}`);
        }
      } catch(e) { log(`❌  ${rec.shopify_id} | email error: ${e.message}`); errors++; }
    }

    const summary = `━━━ Sync done | checked: ${checked} | updated: ${updated} | skipped: ${skipped} | errors: ${errors} | duration: ${((Date.now()-startedAt)/1000).toFixed(1)}s ━━━`;
    log(summary);

    // Save full log to MongoDB for admin panel viewing
    await mdb.collection('tracking_sync_logs').insertOne({
      started_at: startedAt,
      finished_at: new Date(),
      checked, updated, skipped, errors,
      lines: logLines,
    });
    // Keep only last 20 sync logs
    const all = await mdb.collection('tracking_sync_logs').find({}, { projection: { _id: 1 } }).sort({ started_at: -1 }).toArray();
    if (all.length > 20) {
      const toDelete = all.slice(20).map(d => d._id);
      await mdb.collection('tracking_sync_logs').deleteMany({ _id: { $in: toDelete } });
    }
  } catch(e) { console.error('[tracking-sync] fatal error:', e.message); }
}

// ─── Orders DB Backfill ───────────────────────────────────────────────────────
let _syncOrdersRunning = false;
async function syncOrdersToDB({ since } = {}) {
  if (_syncOrdersRunning) return { skipped: true };
  _syncOrdersRunning = true;
  let saved = 0, pages = 0;
  try {
    const min = since || null;
    const orders = await fetchAllOrders('any', min, null);
    pages = Math.ceil(orders.length / 250);
    const ops = orders.map(o => ({
      updateOne: {
        filter: { shopify_id: String(o.shopify_id || o.id) },
        update: { $set: {
          shopify_id: String(o.shopify_id || o.id), name: o.name,
          created_at: o.created_at, updated_at: o.updated_at || o.created_at,
          total_price: o.total_price, subtotal_price: o.subtotal_price || 0,
          total_discounts: o.total_discounts || 0, total_shipping: o.total_shipping || 0,
          total_outstanding: o.total_outstanding || 0, total_paid: o.total_paid || 0,
          discount_codes: o.discount_codes || [],
          financial_status: o.financial_status, fulfillment_status: o.fulfillment_status,
          email: o.email, phone: o.phone,
          tags: Array.isArray(o.tags) ? o.tags : (o.tags||'').split(',').map(t=>t.trim()).filter(Boolean),
          note: o.note || '', customer: o.customer, shipping_address: o.shipping_address,
          line_items: (o.line_items||[]).map(li=>({ ...li, product_id: li.product_id ? String(li.product_id) : null })),
          fulfillments: o.fulfillments || [], _synced_at: new Date().toISOString(),
        }},
        upsert: true,
      }
    }));
    if (ops.length) {
      for (let i = 0; i < ops.length; i += 500) {
        await mdb.collection('orders').bulkWrite(ops.slice(i, i + 500), { ordered: false });
      }
      saved = ops.length;
    }
    // Auto-stage fulfilled orders → ready (if not already at a higher stage)
    const advancedStages = ['pickup','transit','ofd','delivered','rto','cancelled'];
    const fulfilledOrders = orders.filter(o => o.fulfillment_status === 'fulfilled' && o.financial_status !== 'partially_paid');
    if (fulfilledOrders.length) {
      const fids = fulfilledOrders.map(o => String(o.shopify_id || o.id));
      const fExisting = await mdb.collection('order_stage').find({ shopify_id: { $in: fids } }, { projection: { shopify_id: 1, stage: 1 } }).toArray();
      const fMap = Object.fromEntries(fExisting.map(e => [e.shopify_id, e.stage]));
      const fOps = fulfilledOrders
        .filter(o => !advancedStages.includes(fMap[String(o.shopify_id || o.id)]))
        .map(o => ({
          updateOne: {
            filter: { shopify_id: String(o.shopify_id || o.id) },
            update: { $set: { shopify_id: String(o.shopify_id || o.id), stage: 'ready', updated_at: new Date().toISOString() } },
            upsert: true,
          }
        }));
      if (fOps.length) {
        await mdb.collection('order_stage').bulkWrite(fOps, { ordered: false });
        console.log(`[sync-orders] auto-staged ${fOps.length} fulfilled orders → ready`);
      }
    }

    // Auto-stage partially_paid orders that don't yet have partial_collected stage
    const partialOrders = orders.filter(o => o.financial_status === 'partially_paid');
    if (partialOrders.length) {
      const ids = partialOrders.map(o => String(o.shopify_id || o.id));
      const existing = await mdb.collection('order_stage').find({ shopify_id: { $in: ids } }, { projection: { shopify_id: 1, stage: 1 } }).toArray();
      const existingMap = Object.fromEntries(existing.map(e => [e.shopify_id, e.stage]));
      const stageOps = partialOrders
        .filter(o => existingMap[String(o.shopify_id || o.id)] !== 'partial_collected')
        .map(o => ({
          updateOne: {
            filter: { shopify_id: String(o.shopify_id || o.id) },
            update: { $set: { shopify_id: String(o.shopify_id || o.id), stage: 'partial_collected', updated_at: new Date().toISOString() } },
            upsert: true,
          }
        }));
      if (stageOps.length) {
        await mdb.collection('order_stage').bulkWrite(stageOps, { ordered: false });
        console.log(`[sync-orders] auto-staged ${stageOps.length} partially_paid orders → partial_collected`);
      }
    }
    // Auto-stage paid (prepaid) orders that are still sitting at 'new'
    const paidOrders = orders.filter(o => o.financial_status === 'paid');
    if (paidOrders.length) {
      const ids = paidOrders.map(o => String(o.shopify_id || o.id));
      const existing = await mdb.collection('order_stage').find({ shopify_id: { $in: ids } }, { projection: { shopify_id: 1, stage: 1 } }).toArray();
      const existingMap = Object.fromEntries(existing.map(e => [e.shopify_id, e.stage]));
      const stageOps = paidOrders
        .filter(o => ['new','hold',undefined].includes(existingMap[String(o.shopify_id || o.id)]))
        .map(o => ({
          updateOne: {
            filter: { shopify_id: String(o.shopify_id || o.id) },
            update: { $set: { shopify_id: String(o.shopify_id || o.id), stage: 'confirmed', updated_at: new Date().toISOString() } },
            upsert: true,
          }
        }));
      if (stageOps.length) {
        await mdb.collection('order_stage').bulkWrite(stageOps, { ordered: false });
        console.log(`[sync-orders] auto-staged ${stageOps.length} paid orders → confirmed`);
      }
    }

    console.log(`[sync-orders] done — saved ${saved} orders`);
    return { saved, pages };
  } finally { _syncOrdersRunning = false; }
}

app.post('/admin/sync-orders', adminAuth, async (req, res) => {
  const { since } = req.body || {};
  res.json({ ok: true, message: 'Order sync started in background' });
  syncOrdersToDB({ since })
    .then(r => console.log(`[sync-orders] complete:`, r))
    .catch(e => console.error('[sync-orders] error:', e.message));
});

app.get('/admin/sync-orders/status', adminAuth, async (req, res) => {
  const count = await mdb.collection('orders').countDocuments();
  const latest = await mdb.collection('orders').findOne({}, { sort: { _synced_at: -1 }, projection: { _synced_at: 1, name: 1, _id: 0 } });
  res.json({ total_in_db: count, last_synced: latest?._synced_at, last_order: latest?.name, running: _syncOrdersRunning });
});

// ─── Hold Stage Auto-Move ──────────────────────────────────────────────────
// Orders left in 'new' for more than HOLD_AFTER_DAYS are moved to 'hold' and
// trigger a customer email (with WhatsApp confirm button) + an admin alert.
const HOLD_AFTER_DAYS = 7;
let _holdCheckRunning = false;

const HOLD_DEFAULTS = { enabled: false, after_days: 7, max_age_days: 30, auto_confirm_prepaid: true, notify_customer: true, notify_admin: true };
async function getHoldSettings() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { hold_settings: 1, _id: 0 } });
  const h = { ...HOLD_DEFAULTS, ...(doc?.hold_settings || {}) };
  h.enabled = doc?.hold_settings?.enabled === true;
  h.after_days = Math.max(1, parseInt(h.after_days) || 7);
  h.max_age_days = Math.max(0, parseInt(h.max_age_days) || 0);
  return h;
}
// Orders that the hold rules would act on right now (unpaid/COD in 'new' stage, inside the age window)
async function findHoldCandidates(h) {
  const now = Date.now();
  const cutoff = new Date(now - h.after_days * 86400000).toISOString();
  const q = { created_at: h.max_age_days ? { $lte: cutoff, $gte: new Date(now - h.max_age_days * 86400000).toISOString() } : { $lte: cutoff } };
  const candidates = await mdb.collection('orders').find(q, { projection: { shopify_id: 1, name: 1, created_at: 1, email: 1, phone: 1, customer: 1, shipping_address: 1, financial_status: 1, cancelled_at: 1, _id: 0 } }).toArray();
  if (!candidates.length) return [];
  const stages = await mdb.collection('order_stage').find({ shopify_id: { $in: candidates.map(o => o.shopify_id) } }, { projection: { shopify_id: 1, stage: 1, _id: 0 } }).toArray();
  const stageMap = Object.fromEntries(stages.map(x => [x.shopify_id, x.stage]));
  return candidates.filter(o => (stageMap[o.shopify_id] || 'new') === 'new' && !o.cancelled_at && !['voided', 'refunded'].includes((o.financial_status || '').toLowerCase()));
}
app.get('/admin/hold-settings', adminAuth, async (req, res) => {
  try {
    const h = await getHoldSettings();
    const [preview, onHold] = await Promise.all([findHoldCandidates(h), mdb.collection('order_stage').countDocuments({ stage: 'hold' })]);
    res.json({ ...h, would_hold: preview.filter(o => o.financial_status !== 'paid').length, would_confirm: preview.filter(o => o.financial_status === 'paid').length, on_hold_now: onHold });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/admin/hold-settings', adminAuth, async (req, res) => {
  try {
    const b = req.body || {};
    const next = {
      enabled: !!b.enabled,
      after_days: Math.min(90, Math.max(1, parseInt(b.after_days) || 7)),
      max_age_days: Math.min(365, Math.max(0, parseInt(b.max_age_days) || 0)),
      auto_confirm_prepaid: b.auto_confirm_prepaid !== false,
      notify_customer: b.notify_customer !== false,
      notify_admin: b.notify_admin !== false,
    };
    await mdb.collection('settings').updateOne({}, { $set: { hold_settings: next, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true, settings: next });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

async function runHoldCheck() {
  if (_holdCheckRunning) return { skipped: true };
  const hs = await getHoldSettings();
  if (!hs.enabled) return { skipped: true, reason: 'Auto-hold is turned off in Settings' };
  _holdCheckRunning = true;
  let moved = 0;
  try {
    const stillNew = await findHoldCandidates(hs);
    if (!stillNew.length) return { moved: 0 };

    // Prepaid orders should never sit on hold — auto-confirm them instead
    const paidButNew = hs.auto_confirm_prepaid ? stillNew.filter(o => o.financial_status === 'paid') : [];
    if (paidButNew.length) {
      const ops = paidButNew.map(o => ({
        updateOne: {
          filter: { shopify_id: o.shopify_id },
          update: { $set: { shopify_id: o.shopify_id, stage: 'confirmed', updated_at: new Date().toISOString() } },
          upsert: true,
        }
      }));
      await mdb.collection('order_stage').bulkWrite(ops, { ordered: false });
      console.log(`[hold-check] auto-confirmed ${paidButNew.length} prepaid order(s) instead of holding`);
    }

    const toHold = stillNew.filter(o => o.financial_status !== 'paid');
    if (!toHold.length) return { moved: 0 };

    const settings = await mdb.collection('settings').findOne({}, { projection: { whatsapp_number: 1, _id: 0 } });
    const waNumber = (settings?.whatsapp_number || '').replace(/\D/g, '');
    const cfg = await getSmtpConfig();

    for (const order of toHold) {
      await OS.upsert(order.shopify_id, { stage: 'hold', updated_at: new Date().toISOString() });
      moved++;

      const email = order.email;
      const waMessage = encodeURIComponent(`I confirm my order ${order.name}`);
      const whatsappUrl = waNumber ? `https://wa.me/${waNumber}?text=${waMessage}` : `https://wa.me/?text=${waMessage}`;

      if (email && hs.notify_customer && await isStageEmailEnabled('hold')) {
        try {
          await sendEmail({ to: email, subject: `Action needed — confirm your order ${order.name}`, html: templateOrderHold({ order, whatsappUrl }) });
        } catch (e) { console.error(`[hold-check] customer email failed for ${order.name}:`, e.message); }
      } else if (email) {
        console.log(`[hold-check] hold email disabled in Settings — skipping ${order.name}`);
      }

      if (cfg && hs.notify_admin) {
        try {
          await sendEmail({ to: cfg.from || cfg.user, subject: `Order ${order.name} moved to hold`, html: templateOrderHoldAdmin({ order }) });
        } catch (e) { console.error(`[hold-check] admin email failed for ${order.name}:`, e.message); }
      }
    }

    console.log(`[hold-check] moved ${moved} order(s) → hold`);
    return { moved };
  } catch (e) { console.error('[hold-check] error:', e.message); return { error: e.message }; }
  finally { _holdCheckRunning = false; }
}

app.post('/admin/run-hold-check', adminAuth, async (req, res) => {
  try { const r = await runHoldCheck(); console.log('[hold-check] complete:', r); res.json({ ok: true, ...r }); }
  catch (e) { console.error('[hold-check] error:', e.message); res.status(500).json({ error: e.message }); }
});

// Manual trigger endpoint
app.post('/admin/sync-tracking', adminAuth, async (req, res) => {
  res.json({ ok: true, message: 'Tracking sync started' });
  runTrackingSync({ manual: true });
});

app.get('/admin/sync-tracking/status', adminAuth, async (req, res) => {
  const active = await mdb.collection('order_stage').countDocuments({ stage: { $in: ['pickup','transit','ofd'] }, tracking_url: { $exists: true, $ne: '' } });
  const lastRun = await mdb.collection('tracking_sync_logs').findOne({}, { sort: { started_at: -1 } });
  res.json({ active_shipments: active, last_run: lastRun || null });
});

app.get('/admin/sync-tracking/logs', adminAuth, async (req, res) => {
  const logs = await mdb.collection('tracking_sync_logs').find({}).sort({ started_at: -1 }).limit(10).toArray();
  res.json(logs);
});

// ─── Settings ─────────────────────────────────────────────────────────────────
app.get('/admin/settings', adminAuth, async (req, res) => {
  const settings = await mdb.collection('settings').findOne({}, { projection: { _id: 0, shopify_access_token: 0 } });
  res.json(settings || {});
});

app.post('/admin/settings', adminAuth, async (req, res) => {
  try {
    const { whatsapp_number, brand_name } = req.body || {};
    const update = { updated_at: new Date() };
    if (whatsapp_number) update.whatsapp_number = whatsapp_number;
    if (brand_name) update.brand_name = brand_name;
    await mdb.collection('settings').updateOne({}, { $set: update }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Support staff WhatsApp numbers (receive "Talk to a Human" ticket alerts) ──
app.get('/admin/support-staff-wa', adminAuth, async (req, res) => {
  const settings = await mdb.collection('settings').findOne({}, { projection: { support_staff_wa_numbers: 1, _id: 0 } });
  res.json({ numbers: settings?.support_staff_wa_numbers || [] });
});
app.post('/admin/support-staff-wa', adminAuth, async (req, res) => {
  try {
    const { numbers } = req.body || {};
    if (!Array.isArray(numbers)) return res.status(400).json({ error: 'numbers array required' });
    const clean = numbers.map(n => normalizePhone(n)).filter(n => n.length === 10);
    await mdb.collection('settings').updateOne({}, { $set: { support_staff_wa_numbers: clean, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true, numbers: clean });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Support tickets ("Talk to a Human") ─────────────────────────────────────
app.get('/admin/support-tickets', adminAuth, async (req, res) => {
  const tickets = await mdb.collection('support_tickets').find({}).sort({ created_at: -1 }).limit(200).toArray();
  res.json(tickets);
});
app.put('/admin/support-tickets/:ticketId/close', adminAuth, async (req, res) => {
  await mdb.collection('support_tickets').updateOne(
    { ticket_id: req.params.ticketId },
    { $set: { status: 'closed', closed_at: new Date().toISOString() } }
  );
  res.json({ ok: true });
});

app.post('/admin/change-password', adminAuth, async (req, res) => {
  try {
    const { newPassword } = req.body || {};
    if (!newPassword || newPassword.length < 6) return res.status(400).json({ error: 'Password must be at least 6 characters' });
    // Save to settings; admin reads it on next login
    await mdb.collection('settings').updateOne({}, { $set: { admin_password_override: newPassword } }, { upsert: true });
    res.json({ ok: true, message: 'Password updated. Set ADMIN_PASSWORD env var on Render to persist across restarts.' });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Tag Mappings ─────────────────────────────────────────────────────────────
// Maps Shopify order tags → internal stages. Admin configures these.
app.get('/admin/shopify-tags', adminAuth, async (req, res) => {
  try {
    const from = new Date(Date.now() - 90 * 86400000).toISOString();
    const orders = await fetchAllOrders('any', from, null);
    const tags = [...new Set(orders.flatMap(o => o.tags || []))].filter(Boolean).sort();
    res.json(tags);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/tag-mappings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { tag_mappings: 1, _id: 0 } });
  res.json(doc?.tag_mappings || {});
});

app.post('/admin/tag-mappings', adminAuth, async (req, res) => {
  try {
    const { tag_mappings } = req.body || {};
    await mdb.collection('settings').updateOne({}, { $set: { tag_mappings, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Audience Segments ───────────────────────────────────────────────────────
app.get('/admin/audience-segments', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { audience_segments: 1, _id: 0 } });
  res.json(doc?.audience_segments || []);
});

app.post('/admin/audience-segments', adminAuth, async (req, res) => {
  try {
    const { segments } = req.body || {};
    await mdb.collection('settings').updateOne({}, { $set: { audience_segments: segments, updated_at: new Date() } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});


// Apply a Shopify tag to an order
app.post('/admin/reregister-webhooks', adminAuth, async (req, res) => {
  try {
    const webhookKey = `webhooks_registered_${SERVER_URL}`;
    await mdb.collection('settings').updateOne({}, { $unset: { [webhookKey]: '' } }, { upsert: true });
    const { webhooks: existing } = await shopifyREST('/webhooks.json?limit=250');
    const needed = [
      { topic: 'orders/create',       address: `${SERVER_URL}/webhooks/orders/create` },
      { topic: 'orders/updated',      address: `${SERVER_URL}/webhooks/orders/updated` },
      { topic: 'fulfillments/create', address: `${SERVER_URL}/webhooks/fulfillments/create` },
    ];
    const results = [];
    for (const wh of needed) {
      const exists = (existing || []).some(e => e.topic === wh.topic && e.address === wh.address);
      if (!exists) {
        await shopifyREST('/webhooks.json', { method: 'POST', body: JSON.stringify({ webhook: { topic: wh.topic, address: wh.address, format: 'json' } }) });
        results.push(`registered: ${wh.topic}`);
      } else {
        results.push(`already exists: ${wh.topic}`);
      }
    }
    await mdb.collection('settings').updateOne({}, { $set: { [webhookKey]: true } }, { upsert: true });
    res.json({ ok: true, results });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/orders/:id/tag', adminAuth, async (req, res) => {
  try {
    const { tag, remove } = req.body || {};
    const { order } = await shopifyREST(`/orders/${req.params.id}.json?fields=id,tags`);
    const tags = (order.tags || '').split(',').map(t => t.trim()).filter(Boolean);
    let newTags;
    if (remove) newTags = tags.filter(t => t !== tag);
    else if (!tags.includes(tag)) newTags = [...tags, tag];
    else newTags = tags;
    await shopifyREST(`/orders/${req.params.id}.json`, { method: 'PUT', body: JSON.stringify({ order: { id: req.params.id, tags: newTags.join(', ') } }) });
    res.json({ ok: true, tags: newTags });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── R&R Settings ─────────────────────────────────────────────────────────────
app.get('/admin/rr-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { exchange_enabled: 1, return_enabled: 1, return_window_days: 1, force_return_code: 1, exchange_fee: 1, exchange_fee_enabled: 1, _id: 0 } });
  res.json({
    exchange_enabled: doc?.exchange_enabled !== false,
    return_enabled: doc?.return_enabled !== false,
    return_window_days: doc?.return_window_days || 7,
    force_return_code: doc?.force_return_code || '',
    exchange_fee_enabled: doc?.exchange_fee_enabled !== false,
    exchange_fee: doc?.exchange_fee != null ? doc.exchange_fee : 199,
  });
});

app.post('/admin/rr-settings', adminAuth, async (req, res) => {
  try {
    const { exchange_enabled, return_enabled, return_window_days, force_return_code, exchange_fee, exchange_fee_enabled } = req.body || {};
    await mdb.collection('settings').updateOne({}, { $set: {
      exchange_enabled, return_enabled, return_window_days: parseInt(return_window_days) || 7,
      force_return_code: (force_return_code || '').trim(),
      exchange_fee_enabled, exchange_fee: Math.max(0, parseInt(exchange_fee) || 0),
      updated_at: new Date(),
    } }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Tracking Sync Settings ────────────────────────────────────────────────
const TRACKING_SYNC_SCOPES = ['50', '100', '7d', '30d', '80d', 'all'];

app.get('/admin/sync-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { tracking_sync_scope: 1, eshipz_cron_enabled: 1, _id: 0 } });
  res.json({ tracking_sync_scope: doc?.tracking_sync_scope || '100', eshipz_cron_enabled: doc?.eshipz_cron_enabled !== false });
});

app.post('/admin/sync-settings', adminAuth, async (req, res) => {
  try {
    const { tracking_sync_scope, eshipz_cron_enabled } = req.body || {};
    if (tracking_sync_scope && !TRACKING_SYNC_SCOPES.includes(tracking_sync_scope))
      return res.status(400).json({ error: 'Invalid scope' });
    const update = { updated_at: new Date() };
    if (tracking_sync_scope) update.tracking_sync_scope = tracking_sync_scope;
    if (eshipz_cron_enabled !== undefined) update.eshipz_cron_enabled = !!eshipz_cron_enabled;
    await mdb.collection('settings').updateOne({}, { $set: update }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Resolve the configured tracking sync scope to a set of shopify_ids to limit checks to (null = no limit)
async function getTrackingSyncOrderIds() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { tracking_sync_scope: 1, _id: 0 } });
  const scope = doc?.tracking_sync_scope || '100';
  if (scope === 'all') return null;

  if (scope.endsWith('d')) {
    const days = parseInt(scope) || 30;
    const cutoff = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
    const orders = await mdb.collection('orders').find({ created_at: { $gte: cutoff } }, { projection: { shopify_id: 1, _id: 0 } }).toArray();
    return new Set(orders.map(o => o.shopify_id));
  }

  const limit = parseInt(scope) || 100;
  const orders = await mdb.collection('orders').find({}, { projection: { shopify_id: 1, _id: 0 } }).sort({ created_at: -1 }).limit(limit).toArray();
  return new Set(orders.map(o => o.shopify_id));
}

// POST /track/verify-return-code — public, lets a customer unlock returns with admin override code
app.post('/track/verify-return-code', async (req, res) => {
  try {
    const { code } = req.body || {};
    if (!code) return res.json({ valid: false });
    const doc = await mdb.collection('settings').findOne({}, { projection: { force_return_code: 1, _id: 0 } });
    const valid = !!doc?.force_return_code && doc.force_return_code === String(code).trim();
    res.json({ valid });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── ShipSagar Tracking ─────────────────────────────────────────────────────
// Only orders placed on/after this date are pushed to or tracked via ShipSagar.
const SHIPSAGAR_START_DATE = new Date('2026-09-01T00:00:00+05:30');
const shipsagarEligible = (createdAt) => !!createdAt && new Date(createdAt) >= SHIPSAGAR_START_DATE;
// One tracking API across couriers — pushes AWBs on fulfillment, polls status
// on a cron, and reflects status as a Shopify order tag (tag → stage mapping
// is admin-editable on the Tag Mapping settings page, same mechanism used
// for manually-tagged orders).

const SHIPSAGAR_DEFAULT_TAGS = {
  'Pickup Scheduled':  'pickup',
  'In Transit':        'transit',
  'Out For Delivery':  'ofd',
  'Delivered':         'delivered',
  'RTO':                'rto',
  'NDR':                'ndr',
};

// Ensure the default ShipSagar tags exist in the tag-mapping settings (admin
// can rename/repoint them afterwards — we only seed missing keys).
async function ensureShipsagarTagDefaults() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { tag_mappings: 1, _id: 0 } });
  const current = doc?.tag_mappings || {};
  const merged = { ...SHIPSAGAR_DEFAULT_TAGS, ...current };
  if (JSON.stringify(merged) !== JSON.stringify(current)) {
    await mdb.collection('settings').updateOne({}, { $set: { tag_mappings: merged, updated_at: new Date() } }, { upsert: true });
  }
  return merged;
}

// Given a target stage, find which Shopify tag the admin has mapped to it
// (reverse lookup on tag_mappings); falls back to our own default tag name.
function resolveTagForStage(stage, tagMap) {
  const found = Object.entries(tagMap || {}).find(([, s]) => s === stage);
  if (found) return found[0];
  const fallback = Object.entries(SHIPSAGAR_DEFAULT_TAGS).find(([, s]) => s === stage);
  return fallback ? fallback[0] : null;
}

function toShipSagarCourierCode(courier) {
  const c = (courier || '').toLowerCase().replace(/[^a-z]/g, '');
  const map = {
    delhivery: 'DELHIVERY', xpressbees: 'XPRESSBEES', bluedart: 'BLUEDART',
    dtdc: 'DTDC', ecomexpress: 'ECOMEXPRESS', shadowfax: 'SHADOWFAX',
    ekart: 'EKART', shiprocket: 'SHIPROCKET', indiapost: 'INDIAPOST',
  };
  return map[c] || (courier || '').toUpperCase();
}

async function shipsagarPushShipment({ awb, courierCode, orderNo, customerName, email, mobileNo, shipmentType = 'Forward' }) {
  const creds = JSON.parse((await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' }))?.credentials || 'null');
  if (!creds) throw new Error('ShipSagar not connected. Go to Settings → Shipping.');
  const res = await fetch('https://app.shipsagar.com/api/Web/PushShipment', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Token': creds.api_key },
    body: JSON.stringify({
      Token: creds.api_key, ClientCode: creds.client_code,
      TrackingNo: awb, CompanyName: courierCode, CourierCode: courierCode, CountryName: 'India', ShipmentType: shipmentType,
      EmailID: creds.admin_email || email, MobileNo: mobileNo || creds.admin_phone,
      OrderNo: orderNo, CustomerName: customerName,
    }),
    signal: AbortSignal.timeout(15000),
  });
  const out = await res.json();
  if (String(out?.status || '').toUpperCase() === 'ERROR') throw new Error(`ShipSagar: ${out.message || 'push rejected'}`);
  return out;
}
function shipsagarCustomerName(o) {
  const c = o?.customer || {}, a = o?.shipping_address || {};
  return `${c.first_name || c.firstName || a.first_name || a.firstName || ''} ${c.last_name || c.lastName || a.last_name || a.lastName || ''}`.trim() || a.name || 'Customer';
}

// ShipSagar returns trackingDetails double-JSON-encoded, with DUPLICATE keys: the first
// CurrentStatus is the courier's real state (e.g. "RTO In Transit", "DELIVERED") and the second
// is a generic bucket ("INTRANSIT") that JSON.parse keeps — so read the first one from raw text.
function parseShipsagarDate(d, t) {
  const m = String(d || '').match(/^(\d{1,2})-([A-Za-z]{3})-(\d{4})$/);
  if (!m) return 0;
  const mon = ['jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'].indexOf(m[2].toLowerCase());
  const [hh, mm] = String(t || '00:00').split(':').map(n => parseInt(n) || 0);
  return mon < 0 ? 0 : Date.UTC(+m[3], mon, +m[1], hh, mm) - 5.5 * 3600e3;
}
async function shipsagarTrackShipment(awb) {
  const creds = JSON.parse((await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' }))?.credentials || 'null');
  if (!creds) throw new Error('ShipSagar not connected.');
  let data;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const res = await fetch('https://app.shipsagar.com/api/Web/TrackShipment', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Token': creds.api_key },
        body: JSON.stringify({ Token: creds.api_key, ClientCode: creds.client_code, TrackingNo: awb }),
        signal: AbortSignal.timeout(15000),
      });
      const text = await res.text();
      if (!text) throw new Error('empty response');
      data = JSON.parse(text);
      break;
    } catch (e) { if (attempt === 3) throw e; await sleep(attempt * 800); }
  }
  if (data?.status === 'ERROR' || !data?.trackingDetails) return null;
  let raw = data.trackingDetails;
  if (typeof raw === 'string') { try { raw = JSON.parse(raw); } catch { return null; } }
  const rawStr = typeof raw === 'string' ? raw : JSON.stringify(raw);
  const statuses = [...rawStr.matchAll(/"CurrentStatus"\s*:\s*"([^"]*)"/g)].map(m => m[1]);
  let details = raw;
  if (typeof details === 'string') { try { details = JSON.parse(details); } catch { return null; } }
  const history = details?.TrackingHistory || details?.[0]?.TrackingHistory;
  if (!history || !history.length) return null;
  // Latest event by real timestamp (array order isn't reliable and events are often duplicated)
  let latest = history[history.length - 1], best = parseShipsagarDate(latest.ActionDate, latest.ActionTime);
  for (const h of history) { const t = parseShipsagarDate(h.ActionDate, h.ActionTime); if (t >= best) { best = t; latest = h; } }
  const seen = new Set(), clean = [];
  for (const h of history) {
    const key = `${h.ActionDate}|${h.ActionTime}|${h.ActionDescription}|${h.ActionLocation}`;
    if (seen.has(key)) continue; seen.add(key);
    clean.push({ at: parseShipsagarDate(h.ActionDate, h.ActionTime), date: h.ActionDate || '', time: h.ActionTime || '', desc: h.ActionDescription || '', loc: h.ActionLocation || '' });
  }
  clean.sort((a, b) => a.at - b.at);
  return {
    history: clean, statuses,
    description: latest.ActionDescription || '',
    courierStatus: statuses[0] || '',
    timestamp: latest.ActionDate ? `${latest.ActionDate} ${latest.ActionTime || ''}`.trim() : (latest.Timestamp || ''),
    eventMs: best || 0,
  };
}

// ── Analysis logging: keep everything for orders placed 1 Sep → 30 Oct 2026 so the mapping can be tuned ──
const SS_LOG_FROM = new Date('2026-09-01T00:00:00+05:30');
const SS_LOG_UNTIL = new Date('2026-10-31T00:00:00+05:30');
const ssLogActive = () => Date.now() < SS_LOG_UNTIL.getTime();
async function ssLogObservation({ recs, awb, result, newStage, orderCreated }) {
  try {
    if (!ssLogActive() || !result) return;
    const now = new Date();
    const first = recs[0] || {};
    await mdb.collection('shipsagar_tracks').updateOne({ awb }, {
      $set: { awb, shopify_ids: recs.map(r => r.shopify_id), order_name: first.order_name || '', courier: first.courier || '', courier_status: result.courierStatus, all_statuses: result.statuses,
        latest_desc: result.description, latest_event_at: result.eventMs ? new Date(result.eventMs) : null, mapped_stage: newStage, prev_stage: first.stage || '', history: result.history, scan_count: result.history.length, checked_at: now },
      $setOnInsert: { first_seen: now }, $inc: { polls: 1 },
    }, { upsert: true });
    const key = `${(result.courierStatus || '').toLowerCase()} | ${(result.description || '').toLowerCase()}`;
    await mdb.collection('shipsagar_status_catalog').updateOne({ key }, {
      $set: { key, courier_status: result.courierStatus, description: result.description, mapped_stage: newStage, last_seen: now, sample_awb: awb, courier: first.courier || '' },
      $setOnInsert: { first_seen: now }, $inc: { seen: 1 },
    }, { upsert: true });
  } catch (e) { console.warn('[ss-log] observation failed:', e.message); }
}
async function ssLogStageChange({ rec, awb, from, to, result, source }) {
  try {
    if (!ssLogActive()) return;
    await mdb.collection('stage_history').insertOne({ shopify_id: rec.shopify_id, order_name: rec.order_name || '', awb, courier: rec.courier || '', from_stage: from || '', to_stage: to, courier_status: result?.courierStatus || '', description: result?.description || '', event_at: result?.eventMs ? new Date(result.eventMs) : null, source: source || 'shipsagar_cron', at: new Date() });
  } catch (e) { console.warn('[ss-log] stage change failed:', e.message); }
}

function shipsagarStatusToStage(description, courierStatus) {
  const d = (description || '').toLowerCase();
  const cs = (courierStatus || '').toLowerCase();
  const both = `${cs} | ${d}`;
  // 1. Anything on the return leg is RTO — the courier status says so even when the latest scan reads "Out For Delivery"/"Delivered"
  if (/\brto\b|return(ed)?\s*to\s*(origin|shipper)|delivered\s*back\s*to\s*shipper|^returned$|\breturned\b|shipper'?s\s*request|return\s*(initiated|in\s*transit)/.test(both)) return 'rto';
  // 2. Failed delivery / customer-side problems
  if (/undelivered|not\s*delivered|refus(ed|al)|cancell?ed\s*by\s*(consignee|customer)|otp\s*not\s*shared|contact\s*customer\s*service|consignee\s*(not\s*available|has\s*given|unavailable)|not\s*available|no\s*such\s*consignee|premises\s*closed|address\s*(incorrect|incomplete)|incomplete\/incorrect|held\s*at|charges\s*pending|prohibited\s*area|need\s*department|educational\s*institution|wrong\s*pincode|\bndr\b/.test(both)) return 'ndr';
  if (/out\s*for\s*delivery|out_delivery|\bofd\b|on\s*their\s*way\s*to\s*deliver/.test(both)) return 'ofd';
  if (/\bdelivered\b/.test(both)) return 'delivered';
  // Courier tried/registered a pickup but has not actually collected the parcel — keep it in 'ready' so it shows as not picked up
  if (/pickup\s*employee\s*is\s*out|out\s*to\s*p\/u|pickup\s*(has\s*been\s*)?registered|pickup\s*closed/.test(d)) return 'ready';
  if (/picked\s*up|pickup\s*(done|completed|generated)|(pickup|p\/u)\s*(employee|scheduled|assigned|requested|registered)|out\s*to\s*p\/u/.test(both)) return 'pickup';
  return 'transit';
}

// Resolve the configured ShipSagar sync scope to a set of shopify_ids (null = no limit).
async function getShipsagarSyncOrderIds() {
  const doc = await mdb.collection('settings').findOne({}, { projection: { shipsagar_sync_scope: 1, _id: 0 } });
  const scope = doc?.shipsagar_sync_scope || '10';
  if (scope === 'all') return null;

  if (scope === '10') {
    const orders = await mdb.collection('orders').find({ fulfillment_status: 'fulfilled' }, { projection: { shopify_id: 1, _id: 0 } }).sort({ created_at: -1 }).limit(10).toArray();
    return new Set(orders.map(o => o.shopify_id));
  }
  if (scope.endsWith('d')) {
    const days = parseInt(scope) || 30;
    const cutoff = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
    const orders = await mdb.collection('orders').find({ created_at: { $gte: cutoff } }, { projection: { shopify_id: 1, _id: 0 } }).toArray();
    return new Set(orders.map(o => o.shopify_id));
  }
  const limit = parseInt(scope) || 100;
  const orders = await mdb.collection('orders').find({}, { projection: { shopify_id: 1, _id: 0 } }).sort({ created_at: -1 }).limit(limit).toArray();
  return new Set(orders.map(o => o.shopify_id));
}

// Registers every not-yet-pushed AWB for orders placed on/after SHIPSAGAR_START_DATE. Runs in background.
let _shipsagarBackfill = { running: false };
app.post('/admin/shipsagar/register-backfill', adminAuth, async (req, res) => {
  if (_shipsagarBackfill.running) return res.status(409).json({ error: 'Backfill already running', progress: _shipsagarBackfill });
  const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
  if (!creds) return res.status(400).json({ error: 'ShipSagar not connected. Go to Settings → Shipping.' });
  const orders = await mdb.collection('orders').find({ created_at: { $gte: SHIPSAGAR_START_DATE.toISOString() } }).toArray();
  const byId = Object.fromEntries(orders.map(o => [o.shopify_id, o]));
  const recs = await mdb.collection('order_stage').find({
    shopify_id: { $in: Object.keys(byId) }, awb: { $exists: true, $ne: '' }, shipsagar_pushed: { $ne: true },
    stage: { $nin: ['new', 'cancelled'] },
  }).toArray();
  _shipsagarBackfill = { running: true, total: recs.length, done: 0, failed: 0 };
  res.json({ ok: true, total: recs.length });
  (async () => {
    for (const r of recs) {
      const o = byId[r.shopify_id];
      try {
        await shipsagarPushShipment({
          awb: r.awb, courierCode: toShipSagarCourierCode(r.courier), orderNo: o.name,
          customerName: shipsagarCustomerName(o),
          email: o.email || o.contact_email || '', mobileNo: o.phone || o.customer?.phone || o.shipping_address?.phone || '',
        });
        await mdb.collection('order_stage').updateOne({ shopify_id: r.shopify_id }, { $set: { shipsagar_pushed: true } });
        _shipsagarBackfill.done++;
      } catch (e) { _shipsagarBackfill.failed++; console.error(`[shipsagar-backfill] ${o.name} AWB ${r.awb}: ${e.message}`); }
      await sleep(300);
    }
    _shipsagarBackfill.running = false;
    console.log('[shipsagar-backfill] finished', JSON.stringify(_shipsagarBackfill));
  })();
});
app.get('/admin/shipsagar/register-backfill', adminAuth, (req, res) => res.json(_shipsagarBackfill));

async function applyShipsagarTag(shopify_id, tag, prevTag) {
  const { order } = await shopifyREST(`/orders/${shopify_id}.json?fields=id,tags`);
  let tags = (order.tags || '').split(',').map(t => t.trim()).filter(Boolean);
  if (prevTag) tags = tags.filter(t => t !== prevTag);
  if (tag && !tags.includes(tag)) tags.push(tag);
  await shopifyREST(`/orders/${shopify_id}.json`, { method: 'PUT', body: JSON.stringify({ order: { id: shopify_id, tags: tags.join(', ') } }) });
}

let _ssRunning = null; // { since, manual } while a sync is in progress
async function runShipsagarSync(opts = {}) {
  if (_ssRunning) return { skipped: true, reason: 'A ShipSagar sync is already running' };
  _ssRunning = { since: new Date(), manual: !!opts.manual };
  try { return await _runShipsagarSyncInner(opts); }
  finally { _ssRunning = null; }
}
async function _runShipsagarSyncInner({ orderIds, manual } = {}) {
  const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
  if (!creds) return { skipped: true, reason: 'ShipSagar not connected' };

  if (!manual) {
    const cfg = await mdb.collection('settings').findOne({}, { projection: { shipsagar_cron_enabled: 1, _id: 0 } });
    if (cfg?.shipsagar_cron_enabled === false) { console.log('[shipsagar-sync] skipped — ShipSagar cron disabled in Settings'); return { skipped: true, reason: 'ShipSagar cron disabled' }; }
  }

  const startedAt = new Date();
  const logLines = [];
  const stageChanges = []; // per-order detail for report
  const log = (msg) => { console.log(`[shipsagar-sync] ${msg}`); logLines.push(msg); };
  log(`━━━ Sync started at ${startedAt.toISOString()} ━━━`);

  let checked = 0, updated = 0, errors = 0;
  try {
    const tagMap = await ensureShipsagarTagDefaults();

    // Cron always tracks every registered AWB that hasn't reached a terminal stage.
    // Manual calls with explicit orderIds bypass this and use whatever is passed.
    let records;
    if (orderIds) {
      records = await mdb.collection('order_stage').find({
        shopify_id: { $in: [...orderIds] },
        awb: { $exists: true, $ne: '' },
      }).toArray();
    } else {
      // Track every registered AWB, AND catch any order that has an AWB but was never
      // pushed to ShipSagar — this happens when an AWB is set through a path other than
      // the Shopify fulfillments webhook (e.g. manual/bulk AWB entry in the admin panel),
      // since only the webhook handler used to auto-push. The push-or-track logic below
      // already handles not-yet-pushed records; this just makes sure they're in scope.
      records = await mdb.collection('order_stage').find({
        stage: { $nin: ['delivered', 'rto', 'cancelled'] },
        awb: { $exists: true, $ne: '' },
      }).toArray();
    }

    // Enrich records with order_name for reporting
    const orderNames = await mdb.collection('orders').find({ shopify_id: { $in: records.map(r => r.shopify_id) } }, { projection: { shopify_id: 1, name: 1, created_at: 1, _id: 0 } }).toArray();
    const nameMap = Object.fromEntries(orderNames.map(o => [o.shopify_id, o.name]));
    const createdMap = Object.fromEntries(orderNames.map(o => [o.shopify_id, o.created_at]));
    const before = records.length;
    records = records.filter(r => shipsagarEligible(createdMap[r.shopify_id]));
    if (before !== records.length) log(`Skipped ${before - records.length} order(s) placed before 1 Sep 2026`);
    records.forEach(r => { r.order_name = nameMap[r.shopify_id] || r.shopify_id; });

    // Dedupe by AWB — one ShipSagar call per shipment, not per order row
    const byAwb = new Map();
    for (const r of records) {
      if (!byAwb.has(r.awb)) byAwb.set(r.awb, []);
      byAwb.get(r.awb).push(r);
    }
    log(`Found ${byAwb.size} unique AWB(s) across ${records.length} order(s) in scope`);

    for (const [awb, recs] of byAwb) {
      checked++;

      // Register the AWB with ShipSagar first if we haven't already — without
      // this, TrackShipment always comes back "Tracking Not Found".
      const notYetPushed = recs.filter(r => !r.shipsagar_pushed);
      for (const rec of notYetPushed) {
        try {
          const { order } = await shopifyREST(`/orders/${rec.shopify_id}.json?fields=id,name,email,customer,phone`);
          const pushResult = await shipsagarPushShipment({
            awb, courierCode: toShipSagarCourierCode(rec.courier), orderNo: order.name,
            customerName: shipsagarCustomerName(order),
            email: order.email || order.contact_email || '', mobileNo: order.phone || order.customer?.phone || '',
          });
          await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $set: { shipsagar_pushed: true } });
          log(`📤  ${rec.shopify_id} | AWB ${awb} | registered with ShipSagar — ${pushResult?.message || pushResult?.status || 'ok'}`);
        } catch (e) { log(`⚠️  ${rec.shopify_id} | AWB ${awb} | push failed: ${e.message}`); }
      }
      if (notYetPushed.length) await sleep(300);

      let result;
      try { result = await shipsagarTrackShipment(awb); }
      catch (e) { log(`❌  AWB ${awb} | track error: ${e.message}`); errors++; continue; }
      if (!result) { log(`❓  AWB ${awb} | no tracking history yet`); continue; }

      const newStage = shipsagarStatusToStage(result.description, result.courierStatus);
      const newTag = resolveTagForStage(newStage, tagMap);
      await ssLogObservation({ recs, awb, result, newStage });

      for (const rec of recs) {
        if (rec.stage === newStage) {
          log(`✓   ${rec.shopify_id} | AWB ${awb} | ${rec.stage} (no change) | ${result.description}`);
          continue;
        }
        log(`🔄  ${rec.shopify_id} | AWB ${awb} | ${rec.stage} → ${newStage} | ${result.courierStatus ? result.courierStatus + ' · ' : ''}${result.description}`);
        await OS.upsert(rec.shopify_id, { stage: newStage, delivery_status: `${result.courierStatus ? result.courierStatus + ' · ' : ''}${result.description}`, updated_at: new Date().toISOString() });
        await ssLogStageChange({ rec, awb, from: rec.stage, to: newStage, result });
        updated++;
        stageChanges.push({ shopify_id: rec.shopify_id, order_name: rec.order_name || rec.shopify_id, awb, from_stage: rec.stage || 'unknown', to_stage: newStage, courier_message: result.description, timestamp: new Date().toISOString() });

        try { await applyShipsagarTag(rec.shopify_id, newTag, rec.shipsagar_tag); await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $set: { shipsagar_tag: newTag } }); }
        catch (e) { log(`⚠️  ${rec.shopify_id} | tag apply failed: ${e.message}`); }

        const emailsSent = rec.emails_sent || [];
        if (emailsSent.includes(newStage)) continue;
        // Catch-up moves for old courier events must not spam customers with stale "delivered"/"NDR" emails
        if (result.eventMs && Date.now() - result.eventMs > 48 * 3600e3) { await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $addToSet: { emails_sent: newStage } }); continue; }
        try {
          const { order } = await shopifyREST(`/orders/${rec.shopify_id}.json`);
          const email = order.email || order.contact_email;
          const courier = rec.courier || '', trackingUrl = rec.tracking_url || '';
          const imageMap = await fetchProductImages((order.line_items || []).map(li => li.product_id).filter(Boolean));
          const stageEmailOn = await isStageEmailEnabled(newStage);
          if (newStage === 'ndr') {
            if (email && stageEmailOn) await sendEmail({ to: email, subject: `Delivery attempt failed for ${order.name}`, html: templateNDR({ order, message: result.description, imageMap }) });
            const cfg = await getSmtpConfig();
            if (cfg) await sendEmail({ to: cfg.from || cfg.user, subject: `Order ${order.name} flagged NDR`, html: templateNDRAdmin({ order, message: result.description }) });
          } else if (email && stageEmailOn) {
            let html, subject;
            if (newStage === 'transit')        { html = templateInTransit({ order, awb, courier, trackingUrl, imageMap }); subject = `Your order ${order.name} is on the way 📦`; }
            else if (newStage === 'ofd')        { html = templateOFD({ order, awb, courier, trackingUrl, imageMap }); subject = `Your order ${order.name} is out for delivery today! 🛵`; }
            else if (newStage === 'delivered')  { html = templateDelivered({ order, imageMap }); subject = `Your order ${order.name} has been delivered ✅`; }
            if (html) await sendEmail({ to: email, subject, html });
          }
          await mdb.collection('order_stage').updateOne({ shopify_id: rec.shopify_id }, { $addToSet: { emails_sent: newStage } });
        } catch (e) { log(`❌  ${rec.shopify_id} | email error: ${e.message}`); errors++; }
      }
      await sleep(300); // be gentle on ShipSagar's API
    }
  } catch (e) {
    log(`❌  sync error: ${e.message}`); errors++;
  }

  const duration = ((Date.now() - startedAt) / 1000).toFixed(1);
  const summary = `━━━ Sync done | checked: ${checked} | updated: ${updated} | errors: ${errors} | duration: ${duration}s ━━━`;
  log(summary);

  // Persist cron log (last 30 kept)
  try {
    const reportDoc = { started_at: startedAt, finished_at: new Date(), checked, updated, errors, lines: logLines.filter(l => !l.startsWith('✓')), stage_changes: stageChanges, triggered_by: manual ? 'manual' : 'cron' };
    await mdb.collection('shipsagar_cron_log').insertOne(reportDoc);
    if (!ssLogActive()) {
      // Find the 30th-newest log's started_at as a cutoff, then delete anything
      // older than it directly — avoids pulling/sorting the whole (possibly huge) collection.
      const cutoffDoc = await mdb.collection('shipsagar_cron_log')
        .find({}, { projection: { started_at: 1 } })
        .sort({ started_at: -1 })
        .skip(29)
        .limit(1)
        .toArray();
      if (cutoffDoc[0]) {
        await mdb.collection('shipsagar_cron_log').deleteMany({ started_at: { $lt: cutoffDoc[0].started_at } });
      }
    }
  } catch (e) { log(`❌  cron log persist/cleanup error: ${e.message}`); }

  // Send admin email summary if anything changed or errored
  if (updated > 0 || errors > 0) {
    try {
      const cfg = await getSmtpConfig();
      if (cfg) {
        const stageRows = stageChanges.map(c =>
          `<tr><td style="padding:6px 10px;border-bottom:1px solid #eee">${c.order_name}</td><td style="padding:6px 10px;border-bottom:1px solid #eee">${c.awb}</td><td style="padding:6px 10px;border-bottom:1px solid #eee">${c.from_stage}</td><td style="padding:6px 10px;border-bottom:1px solid #eee;font-weight:600">${c.to_stage}</td><td style="padding:6px 10px;border-bottom:1px solid #eee;color:#666;font-size:11px">${c.courier_message}</td></tr>`
        ).join('');
        const adminHtml = `<div style="font-family:sans-serif;max-width:680px;margin:0 auto">
  <div style="background:#111;padding:20px 28px;border-radius:8px 8px 0 0">
    <span style="color:#fff;font-size:18px;font-weight:700">ShipSagar Sync Report</span>
    <span style="color:#aaa;font-size:12px;margin-left:12px">${new Date(startedAt).toLocaleString('en-IN', { timeZone: 'Asia/Kolkata' })} IST</span>
  </div>
  <div style="background:#f9f9f9;padding:20px 28px">
    <div style="display:flex;gap:24px;margin-bottom:20px">
      <div style="background:#fff;padding:14px 20px;border-radius:8px;text-align:center;flex:1;border:1px solid #eee"><div style="font-size:24px;font-weight:700">${checked}</div><div style="font-size:12px;color:#666">Checked</div></div>
      <div style="background:#fff;padding:14px 20px;border-radius:8px;text-align:center;flex:1;border:1px solid #eee"><div style="font-size:24px;font-weight:700;color:#22c55e">${updated}</div><div style="font-size:12px;color:#666">Updated</div></div>
      <div style="background:#fff;padding:14px 20px;border-radius:8px;text-align:center;flex:1;border:1px solid #eee"><div style="font-size:24px;font-weight:700;color:${errors>0?'#ef4444':'#999'}">${errors}</div><div style="font-size:12px;color:#666">Errors</div></div>
      <div style="background:#fff;padding:14px 20px;border-radius:8px;text-align:center;flex:1;border:1px solid #eee"><div style="font-size:24px;font-weight:700">${duration}s</div><div style="font-size:12px;color:#666">Duration</div></div>
    </div>
    ${stageChanges.length > 0 ? `<div style="background:#fff;border-radius:8px;border:1px solid #eee;overflow:hidden">
      <div style="padding:12px 16px;border-bottom:1px solid #eee;font-weight:600;font-size:13px">Stage Movements (${stageChanges.length})</div>
      <table style="width:100%;border-collapse:collapse;font-size:13px">
        <thead><tr style="background:#f3f4f6"><th style="padding:8px 10px;text-align:left">Order</th><th style="padding:8px 10px;text-align:left">AWB</th><th style="padding:8px 10px;text-align:left">From</th><th style="padding:8px 10px;text-align:left">To</th><th style="padding:8px 10px;text-align:left">Courier Message</th></tr></thead>
        <tbody>${stageRows}</tbody>
      </table>
    </div>` : '<p style="color:#666;font-size:13px">No stage changes this run.</p>'}
  </div>
  <div style="background:#111;padding:14px 28px;border-radius:0 0 8px 8px;text-align:center">
    <span style="color:#aaa;font-size:11px">Antortiq Admin Panel · ShipSagar Auto-Sync</span>
  </div>
</div>`;
        await sendEmail({ to: cfg.from || cfg.user, subject: `ShipSagar Sync — ${updated} updated, ${errors} errors (${new Date(startedAt).toLocaleDateString('en-IN',{timeZone:IST_TZ})})`, html: adminHtml });
      }
    } catch (e) { console.error('[shipsagar-sync] admin email error:', e.message); }
  }

  return { checked, updated, errors, stage_changes: stageChanges };
}

// ─── ShipSagar sync monitor (read-only views over the sync logs) ────────────
app.get('/admin/shipsagar/overview', adminAuth, async (req, res) => {
  try {
    const cfg = await mdb.collection('settings').findOne({}, { projection: { shipsagar_cron_enabled: 1, shipsagar_auto_enabled: 1, _id: 0 } });
    const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' }, { projection: { _id: 0, partner: 1 } });
    const last = await mdb.collection('shipsagar_cron_log').find({}, { projection: { lines: 0, stage_changes: 0 } }).sort({ started_at: -1 }).limit(1).toArray();
    const dayStart = new Date(istDayStartUtc(istDateStr(new Date())));
    const weekStart = new Date(Date.now() - 7 * 86400000);
    const [tracks, byStage, today, week, errs, catalog] = await Promise.all([
      mdb.collection('shipsagar_tracks').countDocuments(),
      mdb.collection('shipsagar_tracks').aggregate([{ $group: { _id: '$mapped_stage', n: { $sum: 1 } } }]).toArray(),
      mdb.collection('stage_history').countDocuments({ at: { $gte: dayStart } }),
      mdb.collection('stage_history').countDocuments({ at: { $gte: weekStart } }),
      mdb.collection('shipsagar_cron_log').aggregate([{ $match: { started_at: { $gte: new Date(Date.now() - 86400000) } } }, { $group: { _id: null, errors: { $sum: '$errors' }, runs: { $sum: 1 } } }]).toArray(),
      mdb.collection('shipsagar_status_catalog').countDocuments(),
    ]);
    res.json({
      connected: !!creds, cron_enabled: cfg?.shipsagar_cron_enabled !== false, interval_min: 30,
      running: _ssRunning ? { since: _ssRunning.since, manual: _ssRunning.manual } : null,
      last_run: last[0] || null,
      next_run_est: last[0] ? new Date(new Date(last[0].started_at).getTime() + 30 * 60000) : null,
      tracked: tracks, by_stage: Object.fromEntries(byStage.map(x => [x._id || 'unknown', x.n])),
      changes_today: today, changes_7d: week, errors_24h: errs[0]?.errors || 0, runs_24h: errs[0]?.runs || 0, catalog_size: catalog,
      log_window_until: SS_LOG_UNTIL,
    });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/admin/shipsagar/run-now', adminAuth, async (req, res) => {
  if (_ssRunning) return res.status(409).json({ error: 'A sync is already running', running: _ssRunning });
  const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
  if (!creds) return res.status(400).json({ error: 'ShipSagar not connected. Go to Settings → Shipping.' });
  runShipsagarSync({ manual: true }).then(r => console.log('[shipsagar-sync] manual run done', r?.checked, r?.updated)).catch(e => console.error('[shipsagar-sync] manual run failed:', e.message));
  res.json({ ok: true, message: 'Sync started' });
});
app.get('/admin/shipsagar/changes', adminAuth, async (req, res) => {
  try {
    const { q = '', to = '', source = '' } = req.query;
    const limit = Math.min(200, parseInt(req.query.limit) || 60), skip = parseInt(req.query.skip) || 0;
    const f = {};
    if (to) f.to_stage = to;
    if (source) f.source = source;
    if (q) { const rx = new RegExp(String(q).replace(/[.*+?^${}()|[\]\\#]/g, '\\$&'), 'i'); f.$or = [{ order_name: rx }, { awb: rx }]; }
    const [rows, total] = await Promise.all([
      mdb.collection('stage_history').find(f).sort({ at: -1 }).skip(skip).limit(limit).toArray(),
      mdb.collection('stage_history').countDocuments(f),
    ]);
    res.json({ rows, total });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/shipsagar/track', adminAuth, async (req, res) => {
  try {
    const q = String(req.query.q || '').trim().replace(/^#/, '');
    if (!q) return res.status(400).json({ error: 'Enter an order number or AWB' });
    let order = null, rec = null, awb = null;
    if (/^\d{9,}$/.test(q)) { awb = q; rec = await mdb.collection('order_stage').findOne({ awb }); if (rec) order = await mdb.collection('orders').findOne({ shopify_id: rec.shopify_id }, { projection: { name: 1, created_at: 1, financial_status: 1, total_price: 1, shopify_id: 1, _id: 0 } }); }
    else { order = await mdb.collection('orders').findOne({ name: `#${q}` }, { projection: { name: 1, created_at: 1, financial_status: 1, total_price: 1, shopify_id: 1, _id: 0 } }); if (order) { rec = await mdb.collection('order_stage').findOne({ shopify_id: order.shopify_id }); awb = rec?.awb; } }
    if (!order && !rec) return res.status(404).json({ error: 'No order or AWB found for that search' });
    const track = awb ? await mdb.collection('shipsagar_tracks').findOne({ awb }, { projection: { _id: 0 } }) : null;
    const changes = rec ? await mdb.collection('stage_history').find({ shopify_id: rec.shopify_id }).sort({ at: -1 }).limit(100).toArray() : [];
    const scans = (track?.history || []).map(h => ({ ...h, stage: shipsagarStatusToStage(h.desc, '') }));
    res.json({ order, stage: rec ? { stage: rec.stage, awb: rec.awb, courier: rec.courier, delivery_status: rec.delivery_status, pushed: !!rec.shipsagar_pushed, updated_at: rec.updated_at } : null, track: track ? { ...track, history: undefined } : null, scans, changes });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/shipsagar/tracks', adminAuth, async (req, res) => {
  try {
    const { stage = '' } = req.query;
    const limit = Math.min(200, parseInt(req.query.limit) || 60), skip = parseInt(req.query.skip) || 0;
    const f = stage ? { mapped_stage: stage } : {};
    const [rows, total] = await Promise.all([
      mdb.collection('shipsagar_tracks').find(f, { projection: { history: 0, _id: 0, shopify_ids: 0 } }).sort({ latest_event_at: -1 }).skip(skip).limit(limit).toArray(),
      mdb.collection('shipsagar_tracks').countDocuments(f),
    ]);
    res.json({ rows, total });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/shipsagar/catalog', adminAuth, async (req, res) => {
  res.json(await mdb.collection('shipsagar_status_catalog').find({}, { projection: { _id: 0 } }).sort({ seen: -1 }).limit(300).toArray());
});

app.post('/admin/shipsagar/sync', adminAuth, async (req, res) => {
  try { res.json(await runShipsagarSync({ orderIds: req.body?.orderIds, manual: true })); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Convenience: crosscheck last 50 fulfilled orders specifically
app.post('/admin/shipsagar/sync-50', adminAuth, async (req, res) => {
  try {
    const orders = await mdb.collection('orders').find({ fulfillment_status: 'fulfilled' }, { projection: { shopify_id: 1, _id: 0 } }).sort({ created_at: -1 }).limit(50).toArray();
    const ids = orders.map(o => o.shopify_id);
    res.json(await runShipsagarSync({ orderIds: ids, manual: true }));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/shipsagar/push', adminAuth, async (req, res) => {
  try {
    const { awb, courier, orderId } = req.body || {};
    const { order } = await shopifyREST(`/orders/${orderId}.json?fields=id,name,email,customer,phone`);
    const result = await shipsagarPushShipment({
      awb, courierCode: toShipSagarCourierCode(courier), orderNo: order.name,
      customerName: shipsagarCustomerName(order),
      email: order.email || '', mobileNo: order.phone || order.customer?.phone || '',
    });
    await mdb.collection('order_stage').updateOne({ shopify_id: String(orderId) }, { $set: { shipsagar_pushed: true } });
    res.json({ ok: true, result });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/shipsagar/debug', adminAuth, async (req, res) => {
  try { res.json(await shipsagarTrackShipment(req.query.awb)); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// On-demand live status check for a single order — registers the AWB with
// ShipSagar first if it hasn't been already, then pulls the latest status.
// Shared by the admin order modal's "Refresh" button and the customer track page.
async function refreshShipsagarStatus(shopify_id) {
  const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
  if (!creds) return { connected: false };

  const rec = await OS.get(shopify_id) || {};
  if (!rec.awb) return { connected: true, registered: false, reason: 'no_awb' };

  if (!rec.shipsagar_pushed) {
    try {
      const { order } = await shopifyREST(`/orders/${shopify_id}.json?fields=id,name,email,customer,phone`);
      await shipsagarPushShipment({
        awb: rec.awb, courierCode: toShipSagarCourierCode(rec.courier), orderNo: order.name,
        customerName: shipsagarCustomerName(order),
        email: order.email || order.contact_email || '', mobileNo: order.phone || order.customer?.phone || '',
      });
      await mdb.collection('order_stage').updateOne({ shopify_id }, { $set: { shipsagar_pushed: true } });
    } catch (e) {
      return { connected: true, registered: false, reason: 'push_failed', error: e.message };
    }
  }

  let result;
  try { result = await shipsagarTrackShipment(rec.awb); }
  catch (e) { return { connected: true, registered: true, status: null, error: e.message }; }
  if (!result) return { connected: true, registered: true, status: null };

  const newStage = shipsagarStatusToStage(result.description, result.courierStatus);
  if (newStage !== rec.stage) {
    const tagMap = await ensureShipsagarTagDefaults();
    const newTag = resolveTagForStage(newStage, tagMap);
    await OS.upsert(shopify_id, { stage: newStage, updated_at: new Date().toISOString() });
    try {
      await applyShipsagarTag(shopify_id, newTag, rec.shipsagar_tag);
      await mdb.collection('order_stage').updateOne({ shopify_id }, { $set: { shipsagar_tag: newTag } });
    } catch {}
  }

  return { connected: true, registered: true, status: result.description, stage: newStage, timestamp: result.timestamp };
}

app.get('/admin/orders/:id/shipsagar-status', adminAuth, async (req, res) => {
  try { res.json(await refreshShipsagarStatus(String(req.params.id))); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Public — used by the customer track page's "Refresh" button.
app.get('/track/shipsagar-status', async (req, res) => {
  try {
    const orderId = String(req.query.orderId || '');
    if (!orderId) return res.status(400).json({ error: 'orderId required' });
    res.json(await refreshShipsagarStatus(orderId));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Public — full scan history for the tracking timeline on the customer page.
// Reads the saved log from the sync cron only — no live ShipSagar API call, so it's free to load on every page view.
app.get('/track/scan-history', async (req, res) => {
  try {
    const orderId = String(req.query.orderId || '');
    if (!orderId) return res.status(400).json({ error: 'orderId required' });
    const rec = await OS.get(orderId);
    if (!rec?.awb) return res.json({ scans: [] });
    const track = await mdb.collection('shipsagar_tracks').findOne({ awb: rec.awb }, { projection: { history: 1, courier_status: 1, latest_desc: 1, checked_at: 1, _id: 0 } });
    const scans = (track?.history || []).map(h => ({ date: h.date, time: h.time, desc: h.desc, loc: h.loc })).reverse();
    res.json({ scans, courier_status: track?.courier_status || null, checked_at: track?.checked_at || null });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/shipsagar/logs', adminAuth, async (req, res) => {
  const logs = await mdb.collection('shipsagar_cron_log').find({}, { projection: { lines: 0 } }).sort({ started_at: -1 }).limit(30).toArray();
  res.json(logs);
});

app.get('/admin/shipsagar/logs/:id', adminAuth, async (req, res) => {
  const { ObjectId } = require('mongodb');
  try {
    const doc = await mdb.collection('shipsagar_cron_log').findOne({ _id: new ObjectId(req.params.id) });
    if (!doc) return res.status(404).json({ error: 'Not found' });
    res.json(doc);
  } catch (e) { res.status(400).json({ error: e.message }); }
});

app.get('/admin/shipsagar/test-orders', adminAuth, async (req, res) => {
  const orders = await mdb.collection('orders').find({ fulfillment_status: 'fulfilled' }, { projection: { shopify_id: 1, name: 1, _id: 0 } }).sort({ created_at: -1 }).limit(10).toArray();
  const stages = await mdb.collection('order_stage').find({ shopify_id: { $in: orders.map(o => o.shopify_id) } }, { projection: { shopify_id: 1, awb: 1, courier: 1, stage: 1, _id: 0 } }).toArray();
  const byId = Object.fromEntries(stages.map(s => [s.shopify_id, s]));
  res.json(orders.map(o => ({ ...o, ...byId[o.shopify_id] })));
});

const SHIPSAGAR_SYNC_SCOPES = ['10', '50', '100', '7d', '30d', '80d', 'all'];

app.get('/admin/shipsagar/sync-settings', adminAuth, async (req, res) => {
  const doc = await mdb.collection('settings').findOne({}, { projection: { shipsagar_sync_scope: 1, shipsagar_auto_enabled: 1, shipsagar_cron_enabled: 1, _id: 0 } });
  res.json({
    shipsagar_sync_scope: doc?.shipsagar_sync_scope || '10',
    shipsagar_auto_enabled: doc?.shipsagar_auto_enabled !== false,
    shipsagar_cron_enabled: doc?.shipsagar_cron_enabled !== false,
  });
});

app.post('/admin/shipsagar/sync-settings', adminAuth, async (req, res) => {
  try {
    const { shipsagar_sync_scope, shipsagar_auto_enabled, shipsagar_cron_enabled } = req.body || {};
    if (shipsagar_sync_scope && !SHIPSAGAR_SYNC_SCOPES.includes(shipsagar_sync_scope))
      return res.status(400).json({ error: 'Invalid scope' });
    const update = { updated_at: new Date() };
    if (shipsagar_sync_scope) update.shipsagar_sync_scope = shipsagar_sync_scope;
    if (shipsagar_auto_enabled !== undefined) update.shipsagar_auto_enabled = !!shipsagar_auto_enabled;
    if (shipsagar_cron_enabled !== undefined) update.shipsagar_cron_enabled = !!shipsagar_cron_enabled;
    await mdb.collection('settings').updateOne({}, { $set: update }, { upsert: true });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Theme / homepage banner (admin-only, uses server's own Shopify token) ────
app.get('/admin/theme/homepage-sections', adminAuth, async (req, res) => {
  try {
    const themesRes = await shopifyREST('/themes.json');
    const theme = themesRes.themes.find(t => t.role === 'main');
    if (!theme) return res.status(404).json({ error: 'No main theme found' });
    const indexRes = await shopifyREST(`/themes/${theme.id}/assets.json?asset[key]=templates/index.json`);
    const index = JSON.parse(indexRes.asset.value);
    const sections = Object.entries(index.sections || {}).map(([key, s]) => ({
      key, type: s.type, settings: s.settings,
    }));
    res.json({ theme_id: theme.id, order: index.order, sections });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/admin/theme/asset', adminAuth, async (req, res) => {
  try {
    const { theme_id, key } = req.query;
    if (!theme_id || !key) return res.status(400).json({ error: 'theme_id, key required' });
    const r = await shopifyREST(`/themes/${theme_id}/assets.json?asset[key]=${encodeURIComponent(key)}`);
    res.json({ value: r.asset.value });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/admin/theme/set-homepage-image', adminAuth, express.json({ limit: '15mb' }), async (req, res) => {
  try {
    const { theme_id, section_key, image_setting_key, image_base64, filename, mime_type } = req.body || {};
    if (!theme_id || !section_key || !image_setting_key || !image_base64 || !filename)
      return res.status(400).json({ error: 'theme_id, section_key, image_setting_key, image_base64, filename required' });

    const buf = Buffer.from(image_base64, 'base64');
    const staged = await shopifyGQL(`mutation($input: [StagedUploadInput!]!) {
      stagedUploadsCreate(input: $input) {
        stagedTargets { url resourceUrl parameters { name value } }
        userErrors { message }
      }
    }`, { input: [{ resource: 'FILE', filename, mimeType: mime_type || 'image/png', httpMethod: 'POST', fileSize: String(buf.length) }] });
    const target = staged.data?.stagedUploadsCreate?.stagedTargets?.[0];
    const upErr = staged.data?.stagedUploadsCreate?.userErrors;
    if (!target) return res.status(500).json({ error: 'stagedUploadsCreate failed', details: upErr });

    const form = new FormData();
    for (const p of target.parameters) form.append(p.name, p.value);
    form.append('file', new Blob([buf], { type: mime_type || 'image/png' }), filename);
    const uploadRes = await fetch(target.url, { method: 'POST', body: form });
    if (!uploadRes.ok) return res.status(500).json({ error: 'Staged upload failed', status: uploadRes.status });

    const created = await shopifyGQL(`mutation($files: [FileCreateInput!]!) {
      fileCreate(files: $files) { files { id fileStatus ... on GenericFile { url } ... on MediaImage { image { url } } } userErrors { message } }
    }`, { files: [{ originalSource: target.resourceUrl, contentType: 'IMAGE' }] });
    const cErr = created.data?.fileCreate?.userErrors;
    if (cErr?.length) return res.status(500).json({ error: 'fileCreate failed', details: cErr });
    const fileId = created.data?.fileCreate?.files?.[0]?.id;

    let fileUrl = null;
    for (let i = 0; i < 10 && !fileUrl; i++) {
      await new Promise(r => setTimeout(r, 1000));
      const check = await shopifyGQL(`query($id: ID!) { node(id: $id) { ... on MediaImage { image { url } } } }`, { id: fileId });
      fileUrl = check.data?.node?.image?.url || null;
    }
    if (!fileUrl) return res.status(500).json({ error: 'File processed but URL not ready yet, retry read shortly', file_id: fileId });
    const storedFilename = decodeURIComponent(fileUrl.split('/').pop().split('?')[0]);

    const indexRes = await shopifyREST(`/themes/${theme_id}/assets.json?asset[key]=templates/index.json`);
    const index = JSON.parse(indexRes.asset.value);
    if (!index.sections?.[section_key]) return res.status(404).json({ error: `Section ${section_key} not found` });
    index.sections[section_key].settings[image_setting_key] = `shopify://shop_images/${storedFilename}`;
    await shopifyREST(`/themes/${theme_id}/assets.json`, {
      method: 'PUT',
      body: JSON.stringify({ asset: { key: 'templates/index.json', value: JSON.stringify(index, null, 2) } }),
    });
    res.json({ ok: true, file_id: fileId, file_url: fileUrl, stored_filename: storedFilename });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ─── Health ───────────────────────────────────────────────────────────────────
app.get('/health', (req, res) => res.json({ ok: true, brand: BRAND_NAME, shop: SHOP_DOMAIN }));

// ─── Public Track Routes ──────────────────────────────────────────────────────
function normalizePhone(p = '') {
  const d = p.replace(/\D/g, '');
  return d.startsWith('91') && d.length > 10 ? d.slice(2) : d;
}

function trackingUrlForCourier(courier, awb) {
  const c = (courier || '').toLowerCase();
  if (!awb) return null;
  if (c.includes('delhivery'))  return `https://www.delhivery.com/track/package/${awb}`;
  if (c.includes('shiprocket')) return `https://shiprocket.co/tracking/${awb}`;
  if (c.includes('bluedart'))   return `https://www.bluedart.com/tracking?trackNo=${awb}`;
  if (c.includes('dtdc'))       return `https://www.dtdc.in/tracking.asp?txtrknumber=${awb}`;
  if (c.includes('xpressbee'))  return `https://www.xpressbees.com/shipment/tracking?awbNumber=${awb}`;
  if (c.includes('ecom'))       return `https://ecomexpress.in/tracking/?awb_field=${awb}`;
  if (c.includes('shadowfax'))  return `https://track.shadowfax.in/?awb=${awb}`;
  if (c.includes('ekart'))      return `https://ekartlogistics.com/track?trackingId=${awb}`;
  return null;
}

// GET /track/product-variants/:productId — public, used for exchange size picker
app.get('/track/product-variants/:productId', async (req, res) => {
  try {
    const { productId } = req.params;
    const data = await shopifyREST(`/products/${productId}.json?fields=id,title,options,variants`);
    const product = data.product;
    if (!product) return res.status(404).json({ error: 'Product not found' });
    const variants = (product.variants || []).map(v => ({
      variant_id: String(v.id),
      title: v.title,
      price: v.price,
      available: v.inventory_management ? (v.inventory_quantity > 0 || v.inventory_policy === 'continue') : true,
    }));
    res.json({ product_id: String(product.id), product_title: product.title, options: product.options || [], variants });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// GET /track/order?q=1234&contact=email_or_phone
app.get('/track/order', async (req, res) => {
  try {
    const { q, contact } = req.query;
    if (!q) return res.status(400).json({ error: 'Order number is required' });

    const name = `#${q.replace(/^#/, '').trim()}`;
    const data = await shopifyREST(`/orders.json?name=${encodeURIComponent(name)}&status=any&limit=5`);
    const orders = data.orders || [];

    const skipContact = !contact || contact.trim().toLowerCase() === 'na';
    let order;
    if (skipContact) {
      order = orders[0];
    } else {
      const contactClean = contact.toLowerCase().trim();
      const contactPhone = normalizePhone(contact);
      order = orders.find(o => {
        const oEmail = (o.email || o.contact_email || '').toLowerCase().trim();
        const oPhone = normalizePhone(o.shipping_address?.phone || o.billing_address?.phone || o.phone || '');
        return oEmail === contactClean || (contactPhone.length >= 10 && oPhone === contactPhone);
      });
    }

    if (!order) return res.status(404).json({ error: 'Order not found. Please check your order number and contact details.' });

    const sid = String(order.id);
    const st  = await OS.get(sid) || {};

    // AWB from our DB first, then Shopify fulfillments
    let awb = st.awb || null;
    let courier = st.courier || null;
    let trackingUrl = st.tracking_url || null;
    if (!awb) {
      for (const f of (order.fulfillments || [])) {
        if (f.tracking_number) { awb = f.tracking_number; courier = f.tracking_company || null; trackingUrl = f.tracking_url || null; break; }
      }
    }
    if (!trackingUrl && awb) trackingUrl = trackingUrlForCourier(courier, awb);

    const customerName = order.shipping_address
      ? `${order.shipping_address.first_name || ''} ${order.shipping_address.last_name || ''}`.trim()
      : order.customer ? `${order.customer.first_name || ''} ${order.customer.last_name || ''}`.trim() : '';

    const existingRRs = await mdb.collection('return_requests').find(
      { shopify_order_id: sid },
      { projection: { _id: 0, request_id: 1, type: 1, status: 1, reason: 1, created_at: 1 } }
    ).sort({ created_at: -1 }).toArray();

    // Return/exchange settings from DB
    const rrCfg = await mdb.collection('settings').findOne({}, { projection: { exchange_enabled: 1, return_enabled: 1, return_window_days: 1, exchange_fee: 1, exchange_fee_enabled: 1, _id: 0 } }) || {};

    res.json({
      shopify_order_id: order.id,
      order_name: order.name,
      customer_name: customerName,
      customer_email: order.email || '',
      customer_phone: order.shipping_address?.phone || order.billing_address?.phone || order.phone || '',
      customer_address: order.shipping_address || order.billing_address || null,
      stage: st.stage || 'confirmed',
      financial_status: order.financial_status,
      fulfillment_status: order.fulfillment_status,
      created_at: order.created_at,
      awb, courier, tracking_url: trackingUrl,
      items: (order.line_items || []).map(li => ({
        line_item_id: li.id, title: li.title, variant_title: li.variant_title || '',
        sku: li.sku, qty: li.quantity, price: li.price,
        product_id: li.product_id ? String(li.product_id) : null,
        variant_id: li.variant_id ? String(li.variant_id) : null,
      })),
      return_requests: existingRRs,
      exchange_enabled: rrCfg.exchange_enabled !== false,
      return_enabled: rrCfg.return_enabled !== false,
      return_window_days: rrCfg.return_window_days || 7,
      exchange_fee_enabled: rrCfg.exchange_fee_enabled !== false,
      exchange_fee: rrCfg.exchange_fee != null ? rrCfg.exchange_fee : 199,
    });
  } catch (e) { console.error('GET /track/order:', e.message); res.status(500).json({ error: e.message }); }
});

// GET /track/my-orders?contact=email_or_phone
app.get('/track/my-orders', async (req, res) => {
  try {
    const { contact } = req.query;
    if (!contact || contact.trim().length < 5) return res.status(400).json({ error: 'Please enter a valid email or phone number.' });

    const contactClean = contact.trim().toLowerCase();
    const contactPhone = normalizePhone(contact);
    const isPhone = /^\d{7,}$/.test(contactPhone);

    let allOrders = [];
    let page = await shopifyREST('/orders.json?status=any&limit=250');
    allOrders = allOrders.concat(page.orders || []);
    for (let i = 0; i < 3 && (page.orders || []).length === 250; i++) {
      const lastId = page.orders[page.orders.length - 1]?.id;
      if (!lastId) break;
      page = await shopifyREST(`/orders.json?status=any&limit=250&since_id=${lastId}`);
      allOrders = allOrders.concat(page.orders || []);
    }

    const matched = allOrders.filter(o => {
      const oEmail = (o.email || o.contact_email || '').toLowerCase().trim();
      const oPhone = normalizePhone(o.shipping_address?.phone || o.billing_address?.phone || o.phone || '');
      if (isPhone) return oPhone === contactPhone && contactPhone.length >= 7;
      return oEmail === contactClean && contactClean.includes('@');
    });

    if (!matched.length) return res.status(404).json({ error: 'No orders found for this contact.' });

    const ids = matched.map(o => String(o.id));
    const stages = await mdb.collection('order_stage').find({ shopify_id: { $in: ids } }, { projection: { shopify_id: 1, stage: 1, _id: 0 } }).toArray();
    const stageMap = Object.fromEntries(stages.map(s => [s.shopify_id, s.stage]));

    res.json({
      orders: matched.slice(0, 20).map(o => ({
        shopify_order_id: o.id,
        order_name: o.name,
        created_at: o.created_at,
        stage: stageMap[String(o.id)] || 'confirmed',
        financial_status: o.financial_status,
        item_count: (o.line_items || []).reduce((s, li) => s + li.quantity, 0),
        items_preview: (o.line_items || []).slice(0, 2).map(li => li.title).join(', '),
        total: o.total_price,
      })),
    });
  } catch (e) { console.error('GET /track/my-orders:', e.message); res.status(500).json({ error: e.message }); }
});

// ─── Exchange fee (Razorpay) ───────────────────────────────────────────────
const RAZORPAY_KEY_ID = process.env.RAZORPAY_KEY_ID || '';
const RAZORPAY_KEY_SECRET = process.env.RAZORPAY_KEY_SECRET || '';
const razorpayAuthHeader = () => 'Basic ' + Buffer.from(`${RAZORPAY_KEY_ID}:${RAZORPAY_KEY_SECRET}`).toString('base64');

// POST /track/exchange-fee/create-order — public, creates a Razorpay order for the exchange fee
app.post('/track/exchange-fee/create-order', async (req, res) => {
  try {
    if (!RAZORPAY_KEY_ID || !RAZORPAY_KEY_SECRET)
      return res.status(500).json({ error: 'Payments are not configured yet. Please contact support.' });
    const { shopify_order_id } = req.body || {};
    if (!shopify_order_id) return res.status(400).json({ error: 'shopify_order_id required' });

    const rrCfg = await mdb.collection('settings').findOne({}, { projection: { exchange_fee: 1, exchange_fee_enabled: 1, _id: 0 } }) || {};
    if (rrCfg.exchange_fee_enabled === false) return res.status(400).json({ error: 'Exchange fee is currently disabled.' });
    const amount = rrCfg.exchange_fee != null ? rrCfg.exchange_fee : 199;
    if (amount <= 0) return res.status(400).json({ error: 'Nothing to charge.' });

    const receipt = `exfee_${shopify_order_id}_${Date.now()}`;
    const r = await fetch('https://api.razorpay.com/v1/orders', {
      method: 'POST',
      headers: { Authorization: razorpayAuthHeader(), 'Content-Type': 'application/json' },
      body: JSON.stringify({ amount: amount * 100, currency: 'INR', receipt, notes: { shopify_order_id: String(shopify_order_id), purpose: 'exchange_fee' } }),
    });
    const rpOrder = await r.json();
    if (!r.ok) return res.status(500).json({ error: rpOrder.error?.description || 'Could not create payment order.' });

    await mdb.collection('exchange_fee_payments').insertOne({
      razorpay_order_id: rpOrder.id, shopify_order_id: String(shopify_order_id),
      amount, status: 'created', used: false, created_at: new Date().toISOString(),
    });

    res.json({ razorpay_order_id: rpOrder.id, amount, currency: 'INR', key_id: RAZORPAY_KEY_ID });
  } catch (e) { console.error('POST /track/exchange-fee/create-order:', e.message); res.status(500).json({ error: e.message }); }
});

// POST /track/exchange-fee/verify — public, verifies Razorpay payment signature
app.post('/track/exchange-fee/verify', async (req, res) => {
  try {
    const { razorpay_order_id, razorpay_payment_id, razorpay_signature } = req.body || {};
    if (!razorpay_order_id || !razorpay_payment_id || !razorpay_signature)
      return res.status(400).json({ error: 'Missing payment details' });

    const expected = crypto.createHmac('sha256', RAZORPAY_KEY_SECRET)
      .update(`${razorpay_order_id}|${razorpay_payment_id}`).digest('hex');
    if (expected !== razorpay_signature)
      return res.status(400).json({ error: 'Payment verification failed.' });

    const existing = await mdb.collection('exchange_fee_payments').findOne({ razorpay_order_id });
    if (!existing) return res.status(404).json({ error: 'Payment order not found.' });

    await mdb.collection('exchange_fee_payments').updateOne(
      { razorpay_order_id },
      { $set: { status: 'paid', payment_id: razorpay_payment_id, verified_at: new Date().toISOString() } }
    );

    res.json({ ok: true, payment_id: razorpay_payment_id });
  } catch (e) { console.error('POST /track/exchange-fee/verify:', e.message); res.status(500).json({ error: e.message }); }
});

// POST /track/request — public submit return/exchange
app.post('/track/request', async (req, res) => {
  try {
    const { shopify_order_id, order_name, customer_email, customer_name, customer_phone,
            customer_address1, customer_address2, customer_city, customer_state, customer_pincode,
            type, items, reason, image_urls, shipping_address, override_code, exchange_fee_payment_id } = req.body || {};

    if (!shopify_order_id || !type || !items?.length || !reason)
      return res.status(400).json({ error: 'Missing required fields' });
    if (!['return', 'exchange'].includes(type))
      return res.status(400).json({ error: "type must be 'return' or 'exchange'" });

    const rrCfg = await mdb.collection('settings').findOne({}, { projection: {
      exchange_enabled: 1, return_enabled: 1, return_window_days: 1, force_return_code: 1,
      exchange_fee_enabled: 1, exchange_fee: 1, _id: 0,
    } }) || {};

    const codeOk = !!rrCfg.force_return_code && override_code && rrCfg.force_return_code === String(override_code).trim();

    if (type === 'exchange' && rrCfg.exchange_enabled === false && !codeOk)
      return res.status(403).json({ error: 'Exchanges are currently unavailable for this order.' });
    if (type === 'return' && rrCfg.return_enabled === false && !codeOk)
      return res.status(403).json({ error: 'Returns are currently unavailable for this order.' });

    const windowDays = rrCfg.return_window_days || 7;
    if (!codeOk) {
      try {
        const order = await shopifyREST(`/orders/${shopify_order_id}.json`);
        const createdAt = order?.order?.created_at;
        if (createdAt) {
          const daysSince = (Date.now() - new Date(createdAt).getTime()) / 86400000;
          if (daysSince > windowDays)
            return res.status(403).json({ error: `This order is outside the ${windowDays}-day return/exchange window.` });
        }
      } catch {}
    }

    const feeEnabled = rrCfg.exchange_fee_enabled !== false;
    const feeAmount = rrCfg.exchange_fee != null ? rrCfg.exchange_fee : 199;
    if (type === 'exchange' && feeEnabled && feeAmount > 0) {
      if (!exchange_fee_payment_id)
        return res.status(402).json({ error: 'Exchange fee payment required.', exchange_fee: feeAmount });
      const payment = await mdb.collection('exchange_fee_payments').findOne({ payment_id: exchange_fee_payment_id, status: 'paid' });
      if (!payment)
        return res.status(402).json({ error: 'Exchange fee payment could not be verified.', exchange_fee: feeAmount });
      if (payment.used)
        return res.status(402).json({ error: 'This payment has already been used for another request.' });
    }

    const now = new Date();
    const rand = String(Math.floor(Math.random() * 9000) + 1000);
    const request_id = `RR-${now.toISOString().slice(0, 10).replace(/-/g, '')}-${rand}`;

    const doc = {
      request_id,
      shopify_order_id: String(shopify_order_id),
      order_name: order_name || '',
      customer_email: (customer_email || '').toLowerCase().trim(),
      customer_name: customer_name || '',
      customer_phone: customer_phone || '',
      customer_address1: customer_address1 || '',
      customer_address2: customer_address2 || '',
      customer_city: customer_city || '',
      customer_state: customer_state || '',
      customer_pincode: customer_pincode || '',
      type, items, reason,
      shipping_address: shipping_address || null,
      status: 'pending',
      created_at: now.toISOString(),
      updated_at: now.toISOString(),
      admin_note: '',
      image_urls: Array.isArray(image_urls) ? image_urls : [],
      exchange_fee_payment_id: type === 'exchange' ? (exchange_fee_payment_id || null) : null,
    };

    await mdb.collection('return_requests').insertOne(doc);
    if (type === 'exchange' && exchange_fee_payment_id) {
      await mdb.collection('exchange_fee_payments').updateOne(
        { payment_id: exchange_fee_payment_id },
        { $set: { used: true, request_id, used_at: now.toISOString() } }
      );
    }

    // Notify admin via email (optional, ignore errors)
    try {
      const cfg = await getSmtpConfig();
      if (cfg) {
        await sendEmail({
          to: cfg.from || cfg.user,
          subject: `New ${type} request — ${order_name} (${request_id})`,
          html: emailBase(`<h2 style="font-size:18px;font-weight:700;color:#111;margin:0 0 12px">New ${type} request</h2>
            <p style="font-size:14px;color:#555;">Order: <strong>${order_name}</strong> · ${customer_name} · ${customer_email}</p>
            <p style="font-size:14px;color:#555;margin-top:8px;">Reason: ${reason}</p>
            <p style="font-size:14px;color:#555;margin-top:8px;">Request ID: <strong>${request_id}</strong></p>`),
        });
      }
    } catch {}

    res.json({ success: true, request_id });
  } catch (e) { console.error('POST /track/request:', e.message); res.status(500).json({ error: e.message }); }
});

// ─── Serve HTML ───────────────────────────────────────────────────────────────
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'admin.html')));
app.get('/staff', (req, res) => res.sendFile(path.join(__dirname, 'staff.html')));
app.get('/track', (req, res) => res.sendFile(path.join(__dirname, 'track.html')));
app.get('/returns', (req, res) => res.sendFile(path.join(__dirname, 'returns.html')));

// ─── Start ────────────────────────────────────────────────────────────────────
connectMongo().then(async () => {
  // Load token from DB if not in env
  const dbSettings = await mdb.collection('settings').findOne({}, { projection: { shopify_access_token: 1, shop: 1 } });
  if (!SHOPIFY_TOKEN) {
    if (dbSettings?.shopify_access_token) { SHOPIFY_TOKEN = dbSettings.shopify_access_token; console.log('✅  Shopify token loaded from DB'); }
    else console.warn('⚠️   No Shopify token. Visit /install to connect your store.');
  }
  if (!SHOP_NAME && dbSettings?.shop) {
    SHOP_DOMAIN = dbSettings.shop;
    console.log(`✅  Shop domain loaded from DB: ${SHOP_DOMAIN}`);
  }
  // Load password override from DB
  const s = await mdb.collection('settings').findOne({}, { projection: { admin_password_override: 1 } });
  if (s?.admin_password_override) process.env.ADMIN_PASSWORD = s.admin_password_override;

  // Auto-register Shopify webhooks (only if not already done for this SERVER_URL)
  if (SHOPIFY_TOKEN && SHOP_DOMAIN && !SHOP_DOMAIN.startsWith('.')) {
    const webhookKey = `webhooks_registered_${SERVER_URL}`;
    const alreadyDone = await mdb.collection('settings').findOne({ [webhookKey]: true });
    if (!alreadyDone) {
      try {
        const { webhooks: existing } = await shopifyREST('/webhooks.json?limit=250');
        const needed = [
          { topic: 'orders/create',        address: `${SERVER_URL}/webhooks/orders/create` },
          { topic: 'orders/updated',       address: `${SERVER_URL}/webhooks/orders/updated` },
          { topic: 'fulfillments/create',  address: `${SERVER_URL}/webhooks/fulfillments/create` },
        ];
        for (const wh of needed) {
          const exists = (existing || []).some(e => e.topic === wh.topic && e.address === wh.address);
          if (!exists) {
            await shopifyREST('/webhooks.json', { method: 'POST', body: JSON.stringify({ webhook: { topic: wh.topic, address: wh.address, format: 'json' } }) });
            console.log(`✅  Webhook registered: ${wh.topic}`);
          }
        }
        await mdb.collection('settings').updateOne({}, { $set: { [webhookKey]: true } }, { upsert: true });
        console.log('✅  Webhooks registered and saved to DB');
      } catch (e) { console.warn('⚠️   Webhook registration failed:', e.message); }
    } else {
      console.log('✓   Webhooks already registered');
    }
  }

  app.listen(PORT, () => {
    console.log(`🚀  ${BRAND_NAME} · Powered by Antortiq`);
    console.log(`    Running on port ${PORT}`);
    console.log(`    Admin: ${SERVER_URL}/admin.html`);
    console.log(`    Staff: ${SERVER_URL}/staff`);
    console.log(`    Install: ${SERVER_URL}/install`);
  });

  // Ensure MongoDB indexes for orders collection
  ODB.ensureIndexes().catch(e => console.error('Index creation failed:', e.message));

  if (SHOPIFY_TOKEN && SHOP_DOMAIN && !SHOP_DOMAIN.startsWith('.')) {
    setTimeout(() => {
      // Auto-sync tracking every 2 hours
      runTrackingSync();
      setInterval(runTrackingSync, 2 * 60 * 60 * 1000);

      // Background order refresh: sync last 48h every 30 min to catch any missed webhooks
      const refreshRecentOrders = () => {
        const since = new Date(Date.now() - 48 * 60 * 60 * 1000).toISOString();
        syncOrdersToDB({ since }).catch(e => console.error('[bg-order-refresh]', e.message));
      };
      refreshRecentOrders();
      setInterval(refreshRecentOrders, 30 * 60 * 1000);

      // Move orders stuck in 'new' for 7+ days to 'hold' — runs every 6 hours
      runHoldCheck();
      setInterval(runHoldCheck, 6 * 60 * 60 * 1000);

      // ShipSagar AWB tracking — every 30 min. Re-checks credentials on every tick
      // instead of once at boot, so a transient DB hiccup during startup (or the
      // connection being set up after boot) can never permanently disable it, and
      // any failure is actually logged instead of being swallowed silently.
      const shipsagarAutoSyncTick = async () => {
        try {
          const creds = await mdb.collection('shipping_creds').findOne({ partner: 'shipsagar' });
          if (!creds) { console.log('[shipsagar-sync] auto-sync tick skipped — no ShipSagar credentials connected'); return; }
          await runShipsagarSync();
        } catch (e) {
          console.error('[shipsagar-sync] auto-sync tick error:', e.message);
        }
      };
      shipsagarAutoSyncTick();
      setInterval(shipsagarAutoSyncTick, 30 * 60 * 1000);
      console.log('✅  ShipSagar auto-sync scheduled (every 30 min, re-checks connection each run)');
    }, 30000);
    console.log('✅  Tracking auto-sync enabled (every 2 hours)');
    console.log('✅  Order DB refresh enabled (every 30 min)');
    console.log('✅  Hold-stage auto-move enabled (every 6 hours)');
  }
}).catch(err => { console.error('❌  Startup error:', err.message); process.exit(1); });
