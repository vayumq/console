// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

// Made-up but realistic data shared by the three mockups (a 3-node VayuMQ cluster in Mumbai).
const LOGO = `<svg viewBox="0 0 128 118" aria-hidden="true"><path fill="#FF8700" d="M4 21 C25 8 63 4 94 10 C111 13 122 19 122 26 C122 39 95 47 65 51 C47 54 34 58 29 64 L22 53 C17 44 35 39 61 36 C89 33 111 29 112 24 C113 18 93 15 73 16 C49 17 26 23 13 33 Z M80 50 C99 46 108 50 108 58 C108 70 88 75 71 79 C57 82 48 86 45 91 L38 81 C33 73 47 70 65 67 C82 64 96 60 96 56 C96 53 90 51 80 50 Z M78 81 C90 77 97 79 95 86 C92 96 74 98 62 111 C57 103 62 97 73 91 C81 86 84 83 78 81 Z"/></svg>`;

const D = {
  cluster: { name: "prod-mumbai", kind: "VayuMQ 0.5.0", bootstrap: "kafka.prod.internal:9092", user: "meera", writes: false },
  kpi: { brokers: "3 / 3", topics: 42, internal: 6, partitions: 318, urp: 0, offline: 0, data: "412.6 GB", inRate: "18.4k", inBytes: "21.7 MB/s", outRate: "52.1k", outBytes: "61.0 MB/s", p50: "1.2", p99: "3.8", conns: "1,284", groups: 27 },
  brokers: [
    { id: 1, host: "vayu-1.prod.internal:9092", rack: "ap-south-1a", leaders: 106, replicas: 318, size: "137.9 GB", ctl: true, up: "41d 6h" },
    { id: 2, host: "vayu-2.prod.internal:9092", rack: "ap-south-1b", leaders: 107, replicas: 318, size: "137.2 GB", ctl: false, up: "41d 6h" },
    { id: 3, host: "vayu-3.prod.internal:9092", rack: "ap-south-1c", leaders: 105, replicas: 318, size: "137.5 GB", ctl: false, up: "12d 3h" },
  ],
  busiest: [
    ["orders.v2", "6,420", "7.9 MB/s", "19,260"],
    ["clickstream.raw", "5,312", "4.1 MB/s", "5,312"],
    ["inventory.adjustments", "3,905", "2.2 MB/s", "11,715"],
    ["payments.captured", "2,180", "1.6 MB/s", "8,720"],
    ["notifications.outbox", "410", "0.3 MB/s", "410"],
  ],
  groups: [
    ["analytics-sink", "Stable", 4, "342,119", "rising"],
    ["fulfilment-svc", "Stable", 6, "12,480", "rising"],
    ["search-indexer", "Stable", 3, "1,204", "falling"],
    ["fraud-scorer", "Stable", 8, "88", "flat"],
    ["ledger-writer", "Stable", 3, "0", "flat"],
  ],
  events: [
    ["14:02", "Broker 3 rejoined the cluster after restart"],
    ["13:41", "Partition reassignment for payments.captured finished"],
    ["11:15", "Group analytics-sink rebalanced (4 members)"],
  ],
  // name, partitions, rf, messages, size, retention, cleanup, in/s, consumers, flags
  topics: [
    ["audit.events", 6, 3, "18,402,115", "9.8 GB", "90 days", "delete", "142", 1, ""],
    ["clickstream.raw", 24, 3, "1,204,881,402", "201.4 GB", "3 days", "delete", "5,312", 2, ""],
    ["customers.profile", 6, 3, "2,118,904", "1.1 GB", "forever", "compact", "38", 4, ""],
    ["fraud.scores", 12, 3, "88,410,276", "12.6 GB", "14 days", "delete", "2,160", 1, ""],
    ["inventory.adjustments", 12, 3, "301,559,018", "38.0 GB", "7 days", "delete", "3,905", 3, ""],
    ["inventory.snapshot", 12, 3, "418,220", "640.2 MB", "forever", "compact", "4", 2, ""],
    ["ledger.entries", 6, 3, "64,881,930", "21.3 GB", "forever", "delete", "1,090", 1, ""],
    ["notifications.outbox", 6, 3, "9,120,447", "2.8 GB", "2 days", "delete", "410", 2, ""],
    ["orders.dlq", 3, 3, "1,182", "1.9 MB", "30 days", "delete", "0", 0, ""],
    ["orders.v2", 12, 3, "512,004,113", "96.7 GB", "7 days", "delete", "6,420", 5, ""],
    ["payments.captured", 12, 3, "140,226,810", "24.1 GB", "30 days", "delete", "2,180", 4, ""],
    ["payments.refunds", 6, 3, "1,904,551", "412.8 MB", "30 days", "delete", "11", 2, ""],
    ["search.reindex", 6, 3, "0", "0 B", "1 day", "delete", "0", 1, "empty"],
    ["shipments.events", 12, 3, "40,118,927", "6.2 GB", "14 days", "delete", "760", 3, ""],
    ["users.sessions", 12, 3, "7,402,118", "1.4 GB", "1 day", "compact,delete", "620", 1, ""],
    ["vayu.schedule", 12, 3, "48,210", "18.3 MB", "7 days", "delete", "26", 0, "internal"],
    ["__consumer_offsets", 50, 3, "3,118,402", "402.1 MB", "forever", "compact", "–", 0, "internal"],
    ["_schemas", 1, 3, "214", "96.0 KB", "forever", "compact", "–", 0, "internal"],
  ],
  messages: [
    [3, "1,204,881", "14:06:31.112", "ord_01JF8Q2M4ZK3", "PAID", "2,499.00", "Pune", 3, 412],
    [7, "1,198,204", "14:06:31.087", "ord_01JF8Q2M3XW1", "PAID", "18,750.00", "Mumbai", 1, 398],
    [0, "1,207,532", "14:06:30.990", "ord_01JF8Q2M1B7T", "CREATED", "649.00", "Nagpur", 2, 405],
    [11, "1,201,117", "14:06:30.941", "ord_01JF8Q2KZN4D", "PAID", "1,120.00", "Thane", 4, 417],
    [3, "1,204,880", "14:06:30.902", "ord_01JF8Q2KY2RE", "CANCELLED", "3,299.00", "Pune", 1, 421],
    [5, "1,199,876", "14:06:30.877", "ord_01JF8Q2KX0QH", "PAID", "799.00", "Nashik", 2, 401],
    [9, "1,203,004", "14:06:30.815", "ord_01JF8Q2KVPAA", "PAID", "12,400.00", "Mumbai", 6, 433],
    [1, "1,206,219", "14:06:30.790", "ord_01JF8Q2KTB3M", "CREATED", "459.00", "Kolhapur", 1, 396],
    [7, "1,198,203", "14:06:30.744", "ord_01JF8Q2KS8NC", "PAID", "5,980.00", "Mumbai", 3, 410],
    [4, "1,200,447", "14:06:30.702", "ord_01JF8Q2KQK1V", "REFUNDED", "1,349.00", "Aurangabad", 1, 419],
    [2, "1,205,991", "14:06:30.661", "ord_01JF8Q2KP4ZX", "PAID", "27,000.00", "Pune", 2, 404],
    [10, "1,202,558", "14:06:30.630", "ord_01JF8Q2KNHT0", "PAID", "389.00", "Solapur", 1, 395],
    [6, "1,197,310", "14:06:30.598", "ord_01JF8Q2KM2E9", "CREATED", "2,150.00", "Mumbai", 2, 408],
    [8, "1,203,775", "14:06:30.541", "ord_01JF8Q2KK9WS", "PAID", "8,999.00", "Navi Mumbai", 1, 402],
    [3, "1,204,879", "14:06:30.502", "ord_01JF8Q2KJ7P2", "PAID", "640.00", "Pune", 3, 411],
    [0, "1,207,531", "14:06:30.470", "ord_01JF8Q2KH0MF", "PAID", "15,499.00", "Mumbai", 1, 400],
    [11, "1,201,116", "14:06:30.433", "ord_01JF8Q2KFZ6R", "CREATED", "1,099.00", "Thane", 2, 403],
    [5, "1,199,875", "14:06:30.401", "ord_01JF8Q2KE3BN", "PAID", "4,250.00", "Nashik", 5, 426],
  ],
};

function value(m) {
  return `{"order_id":"${m[3]}","customer":"cus_7Y${m[1].slice(-3)}KQ","status":"${m[4]}","amount":{"value":${m[5].replace(/[,.]/g, "")},"currency":"INR"},"items":${m[7]},"city":"${m[6]}"}`;
}

function pretty(m) {
  const amt = m[5].replace(/[,.]/g, "");
  return `{
  "order_id": "${m[3]}",
  "customer": "cus_7Y${m[1].slice(-3)}KQ",
  "status": "${m[4]}",
  "amount": { "value": ${amt}, "currency": "INR" },
  "items": ${m[7]},
  "city": "${m[6]}",
  "placed_at": "2026-12-24T08:36:30.${m[2].slice(-3)}Z"
}`;
}

// Deterministic throughput series (messages/s in and out, 5 minutes at 2 s).
function series(n, base, swing, seed) {
  let s = seed, out = [];
  for (let i = 0; i < n; i++) {
    s = (s * 9301 + 49297) % 233280;
    out.push(base + swing * Math.sin(i / 9) + swing * 0.35 * Math.sin(i / 2.3) + (s / 233280 - 0.5) * swing * 0.5);
  }
  return out;
}

// An SVG polyline (and optional area) for a series in a w x h box.
function spark(vals, w, h, { max, area, stroke = "#E8590C", width = 1.5, fill = "rgba(255,153,51,.10)" } = {}) {
  const m = max || Math.max(...vals) * 1.1;
  const pts = vals.map((v, i) => `${((i / (vals.length - 1)) * w).toFixed(1)},${(h - (v / m) * h).toFixed(1)}`).join(" ");
  const a = area ? `<polygon points="0,${h} ${pts} ${w},${h}" fill="${fill}"/>` : "";
  return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none">${a}<polyline points="${pts}" fill="none" stroke="${stroke}" stroke-width="${width}" vector-effect="non-scaling-stroke"/></svg>`;
}

const $ = (sel, html) => { document.querySelector(sel).innerHTML = html; };
const map = (xs, f) => xs.map(f).join("");
