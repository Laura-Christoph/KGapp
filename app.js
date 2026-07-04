// ---------- Settings ----------
const Settings = {
  load() {
    return {
      token: localStorage.getItem("hf_token") || "",
      extractModel: localStorage.getItem("extract_model") || "zai-org/GLM-5.2:novita",
      chatModel: localStorage.getItem("chat_model") || "zai-org/GLM-5.2:novita",
    };
  },
  save(token, extractModel, chatModel) {
    localStorage.setItem("hf_token", token);
    localStorage.setItem("extract_model", extractModel);
    localStorage.setItem("chat_model", chatModel);
  },
};

// ---------- IndexedDB ----------
const DB_NAME = "wissensgraph";
const STORE = "triples";
let dbPromise = null;

function openDB() {
  if (dbPromise) return dbPromise;
  dbPromise = new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(STORE)) {
        const store = db.createObjectStore(STORE, { keyPath: "id", autoIncrement: true });
        store.createIndex("source", "source", { unique: false });
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
  return dbPromise;
}

async function addTriples(triples) {
  const db = await openDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readwrite");
    const store = tx.objectStore(STORE);
    triples.forEach((t) => store.add(t));
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

async function getAllTriples() {
  const db = await openDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readonly");
    const req = tx.objectStore(STORE).getAll();
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

async function deleteTriple(id) {
  const db = await openDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readwrite");
    tx.objectStore(STORE).delete(id);
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

async function clearTriples() {
  const db = await openDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readwrite");
    tx.objectStore(STORE).clear();
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

// ---------- Hugging Face API ----------
async function callHF(model, messages) {
  const { token } = Settings.load();
  if (!token) throw new Error("Kein HF-Token gesetzt (siehe Einstellungen).");
  const res = await fetch("https://router.huggingface.co/v1/chat/completions", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ model, messages }),
  });
  if (!res.ok) {
    const t = await res.text();
    throw new Error(`HF API Fehler ${res.status}: ${t.slice(0, 200)}`);
  }
  const data = await res.json();
  return data.choices[0].message.content;
}

// ---------- Text extraction ----------
async function fetchTextFromUrl(url) {
  // r.jina.ai is a free reader service that returns clean, CORS-friendly text for any URL
  const readerUrl = `https://r.jina.ai/${url}`;
  const res = await fetch(readerUrl);
  if (!res.ok) throw new Error(`Konnte Seite nicht laden (Status ${res.status}).`);
  return res.text();
}

async function extractTextFromPdfFile(file) {
  pdfjsLib.GlobalWorkerOptions.workerSrc =
    "https://cdnjs.cloudflare.com/ajax/libs/pdf.js/3.11.174/pdf.worker.min.js";
  const buf = await file.arrayBuffer();
  const pdf = await pdfjsLib.getDocument({ data: buf }).promise;
  let full = "";
  for (let i = 1; i <= pdf.numPages; i++) {
    const page = await pdf.getPage(i);
    const content = await page.getTextContent();
    full += content.items.map((it) => it.str).join(" ") + "\n\n";
  }
  return full;
}

function chunkText(text, maxWords = 350) {
  const words = text.split(/\s+/).filter(Boolean);
  const chunks = [];
  for (let i = 0; i < words.length; i += maxWords) {
    chunks.push(words.slice(i, i + maxWords).join(" "));
  }
  return chunks;
}

// ---------- Triple extraction ----------
function parseTriplesFromModelOutput(raw) {
  let text = raw.trim();
  // strip code fences if present
  text = text.replace(/^```(json)?/i, "").replace(/```$/, "").trim();
  const start = text.indexOf("[");
  const end = text.lastIndexOf("]");
  if (start === -1 || end === -1) return [];
  try {
    const arr = JSON.parse(text.slice(start, end + 1));
    return arr
      .filter((t) => t && t.subject && t.relation && t.object)
      .map((t) => ({
        subject: String(t.subject).trim(),
        relation: String(t.relation).trim(),
        object: String(t.object).trim(),
      }));
  } catch (e) {
    return [];
  }
}

async function extractTriplesFromChunk(chunk, source) {
  const { extractModel } = Settings.load();
  const prompt = `Extrahiere Fakten aus dem folgenden Text als Wissensgraph-Tripel.
Antworte AUSSCHLIESSLICH mit einem JSON-Array, keine Erklärung, kein Markdown.
Format: [{"subject": "...", "relation": "...", "object": "..."}]
Nur klare, im Text explizit genannte Fakten. Maximal 15 Tripel.

Text:
"""${chunk}"""`;
  const raw = await callHF(extractModel, [{ role: "user", content: prompt }]);
  const triples = parseTriplesFromModelOutput(raw);
  return triples.map((t) => ({ ...t, source, ts: Date.now() }));
}

async function ingestPipeline(text, sourceLabel, logFn) {
  const chunks = chunkText(text);
  logFn(`${chunks.length} Textabschnitt(e) gefunden.`);
  let total = 0;
  for (let i = 0; i < chunks.length; i++) {
    try {
      const triples = await extractTriplesFromChunk(chunks[i], sourceLabel);
      if (triples.length) {
        await addTriples(triples);
        total += triples.length;
      }
      logFn(`Abschnitt ${i + 1}/${chunks.length}: ${triples.length} Fakten`, "ok");
    } catch (e) {
      logFn(`Abschnitt ${i + 1}/${chunks.length}: Fehler — ${e.message}`, "err");
    }
  }
  logFn(`Fertig. ${total} Fakten insgesamt gespeichert.`, "ok");
  await renderGraph();
}

// ---------- Retrieval (keyword-based) ----------
const STOPWORDS = new Set([
  "der","die","das","und","oder","ist","sind","was","wie","wer","wo","wann","warum",
  "ein","eine","einen","einem","einer","des","dem","den","zu","im","in","auf","für",
  "the","a","an","is","are","what","how","who","where","when","why","of","to","in","on","for","and","or"
]);

function tokenize(str) {
  return str
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s]/gu, " ")
    .split(/\s+/)
    .filter((w) => w.length > 1 && !STOPWORDS.has(w));
}

async function retrieveRelevantTriples(question, topN = 30) {
  const all = await getAllTriples();
  const qTokens = tokenize(question);
  if (qTokens.length === 0 || all.length === 0) return all.slice(-topN);

  const scored = all.map((t) => {
    const hay = tokenize(`${t.subject} ${t.relation} ${t.object}`);
    const score = qTokens.reduce((s, qt) => s + (hay.includes(qt) ? 1 : 0), 0);
    return { t, score };
  });
  scored.sort((a, b) => b.score - a.score);
  const relevant = scored.filter((s) => s.score > 0).slice(0, topN);
  if (relevant.length === 0) return all.slice(-topN); // fallback: most recent facts
  return relevant.map((s) => s.t);
}

async function askQuestion(question) {
  const { chatModel } = Settings.load();
  const context = await retrieveRelevantTriples(question);
  const factLines = context
    .map((t) => `- ${t.subject} — ${t.relation} — ${t.object} (Quelle: ${t.source})`)
    .join("\n");
  const system = `Du beantwortest Fragen ausschließlich auf Basis der folgenden Fakten aus einem Wissensgraphen. Wenn die Fakten die Frage nicht beantworten, sag das ehrlich. Antworte auf Deutsch, klar und knapp.

Fakten:
${factLines || "(keine passenden Fakten gefunden)"}`;
  const answer = await callHF(chatModel, [
    { role: "system", content: system },
    { role: "user", content: question },
  ]);
  return answer;
}

// ---------- UI wiring ----------
function log(el, msg, cls) {
  const line = document.createElement("div");
  if (cls) line.className = cls;
  line.textContent = msg;
  el.appendChild(line);
  el.scrollTop = el.scrollHeight;
}

function setStatus(msg) {
  document.getElementById("statusDot").textContent = msg;
}

async function renderGraph() {
  const all = await getAllTriples();
  document.getElementById("statTriples").textContent = all.length;
  const sources = new Set(all.map((t) => t.source));
  document.getElementById("statSources").textContent = sources.size;

  const list = document.getElementById("tripleList");
  list.innerHTML = "";
  if (all.length === 0) {
    list.innerHTML =
      '<p style="color:var(--muted); font-size:0.85rem;">Noch keine Fakten. Füge zuerst einen Link hinzu.</p>';
    return;
  }
  all
    .slice()
    .reverse()
    .forEach((t) => {
      const row = document.createElement("div");
      row.className = "triple";
      row.innerHTML = `<span>${escapeHtml(t.subject)} <span class="rel">${escapeHtml(
        t.relation
      )}</span> ${escapeHtml(t.object)}</span><span class="del" data-id="${t.id}">✕</span>`;
      list.appendChild(row);
    });
  list.querySelectorAll(".del").forEach((btn) => {
    btn.addEventListener("click", async () => {
      await deleteTriple(Number(btn.dataset.id));
      await renderGraph();
    });
  });
}

function escapeHtml(s) {
  return s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function addChatMsg(text, role) {
  const chatLog = document.getElementById("chatLog");
  const div = document.createElement("div");
  div.className = `msg ${role}`;
  div.textContent = text;
  chatLog.appendChild(div);
  chatLog.scrollTop = chatLog.scrollHeight;
  return div;
}

document.addEventListener("DOMContentLoaded", () => {
  // tab switching
  document.querySelectorAll("nav.tabbar .tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("nav.tabbar .tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
      btn.classList.add("active");
      document.getElementById(btn.dataset.view).classList.add("active");
      if (btn.dataset.view === "view-graph") renderGraph();
    });
  });

  // settings
  const s = Settings.load();
  document.getElementById("hfToken").value = s.token;
  document.getElementById("extractModel").value = s.extractModel;
  document.getElementById("chatModel").value = s.chatModel;
  document.getElementById("btnSaveSettings").addEventListener("click", () => {
    Settings.save(
      document.getElementById("hfToken").value.trim(),
      document.getElementById("extractModel").value.trim(),
      document.getElementById("chatModel").value.trim()
    );
    const el = document.getElementById("settingsLog");
    el.textContent = "";
    log(el, "Gespeichert.", "ok");
  });

  // ingest: URL
  document.getElementById("btnIngestUrl").addEventListener("click", async () => {
    const url = document.getElementById("urlInput").value.trim();
    const logEl = document.getElementById("ingestLog");
    logEl.textContent = "";
    if (!url) return log(logEl, "Bitte eine URL eingeben.", "err");
    setStatus("lädt...");
    try {
      log(logEl, `Lade Text von ${url} ...`);
      const text = await fetchTextFromUrl(url);
      await ingestPipeline(text, url, (m, c) => log(logEl, m, c));
    } catch (e) {
      log(logEl, `Fehler: ${e.message}`, "err");
    }
    setStatus("bereit");
  });

  // ingest: PDF upload
  document.getElementById("btnIngestPdf").addEventListener("click", async () => {
    const fileInput = document.getElementById("pdfInput");
    const logEl = document.getElementById("ingestLog");
    logEl.textContent = "";
    const file = fileInput.files[0];
    if (!file) return log(logEl, "Bitte zuerst eine PDF-Datei auswählen.", "err");
    setStatus("lädt...");
    try {
      log(logEl, `Extrahiere Text aus ${file.name} ...`);
      const text = await extractTextFromPdfFile(file);
      await ingestPipeline(text, file.name, (m, c) => log(logEl, m, c));
    } catch (e) {
      log(logEl, `Fehler: ${e.message}`, "err");
    }
    setStatus("bereit");
  });

  // graph: clear
  document.getElementById("btnClearGraph").addEventListener("click", async () => {
    if (!confirm("Wirklich alle gespeicherten Fakten löschen?")) return;
    await clearTriples();
    await renderGraph();
  });

  // chat
  const chatInput = document.getElementById("chatInput");
  document.getElementById("btnAsk").addEventListener("click", sendChat);
  chatInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      sendChat();
    }
  });

  async function sendChat() {
    const q = chatInput.value.trim();
    if (!q) return;
    chatInput.value = "";
    addChatMsg(q, "user");
    const thinking = addChatMsg("...", "assistant");
    setStatus("denkt nach...");
    try {
      const answer = await askQuestion(q);
      thinking.textContent = answer;
    } catch (e) {
      thinking.textContent = `Fehler: ${e.message}`;
    }
    setStatus("bereit");
  }

  renderGraph();

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("sw.js").catch(() => {});
  }
});
