#!/usr/bin/env node
// LanBerri data pipeline.
// Downloads the open job feeds, keeps current offers, normalises them and writes
// small JSON files for the app:  <out>/v1/jobs.json, <out>/v1/public.json, <out>/v1/meta.json
// Usage: node build-data.mjs [outDir]   (Node 20+, no dependencies)

import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";

const OUT = process.argv[2] || "out";
const UA = "LanBerri-data/1.0 (open data reuse; +https://roseateros.github.io/lanberri/)";
const DESC_MAX = 600;
const MAX_AGE_DAYS = 60;      // regional private offers older than this are dropped
const BOE_DAYS = 30;          // public-sector calls from the last N days of the BOE

// ---------- helpers ----------

async function fetchRaw(url, { headers = {}, tries = 4 } = {}) {
  let last;
  for (let i = 0; i < tries; i++) {
    try {
      const res = await fetch(url, {
        headers: { "User-Agent": UA, ...headers },
        signal: AbortSignal.timeout(120_000),
      });
      if (res.status === 404) return null;
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return new Uint8Array(await res.arrayBuffer());
    } catch (e) {
      last = e;
      await new Promise((r) => setTimeout(r, 2000 * (i + 1)));
    }
  }
  throw new Error(`${url}: ${last?.message}`);
}

const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };
function decodeEntities(s) {
  return s.replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (m, e) => {
    if (e[0] === "#") {
      const n = e[1].toLowerCase() === "x" ? parseInt(e.slice(2), 16) : parseInt(e.slice(1), 10);
      return Number.isFinite(n) ? String.fromCodePoint(n) : m;
    }
    return ENTITIES[e.toLowerCase()] ?? m;
  });
}

function cleanText(s, max = DESC_MAX) {
  if (!s) return "";
  let t = String(s)
    .replace(/<\s*(br|\/p|\/li|\/div)\s*\/?>/gi, "\n")
    .replace(/<[^>]+>/g, " ");
  t = decodeEntities(t)
    .replace(/�/g, "")
    .replace(/[ \t ]+/g, " ")
    .replace(/ *\n */g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .replace(/([a-zà-ÿ)])\.{1,2}([A-ZÀ-Ý])/g, "$1. $2")
    .replace(/\.\.(\s)/g, ".$1")
    .replace(/([a-zà-ÿ]):([A-ZÀ-Ý])/g, "$1: $2")
    .trim();
  if (t.length > max) t = t.slice(0, max).replace(/\s+\S*$/, "") + "…";
  return t;
}

function titleCase(s) {
  if (!s) return "";
  const t = String(s).trim();
  if (t !== t.toUpperCase()) return t;
  const small = new Set(["de", "del", "la", "las", "el", "los", "y", "e", "en", "a", "o", "para", "por", "con", "d'", "i", "les", "els", "per", "amb", "al", "als", "dels"]);
  return t
    .toLowerCase()
    .split(/(\s+|\/|-|\()/)
    .map((w, i) => (i > 0 && small.has(w) ? w : w.charAt(0).toUpperCase() + w.slice(1)))
    .join("")
    .replace(/(\s)([DL])'(\p{L})/gu, (_, sp, a, c) => sp + a.toLowerCase() + "'" + c.toUpperCase());
}

// "Escala, L'" -> "L'Escala", "Hospitalet de Llobregat, L'" -> "L'Hospitalet de Llobregat", "Garriga, La" -> "La Garriga"
function placeName(s) {
  const t = titleCase(s);
  const m = /^(.+?),\s*(l'|el|la|els|les|lo|los|las|o|a|es|sa|ses)$/i.exec(t);
  if (!m) return t;
  const art = m[2].charAt(0).toUpperCase() + m[2].slice(1).toLowerCase();
  return art.endsWith("'") ? art + m[1] : art + " " + m[1];
}

function dmyToIso(s) {
  const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})/.exec(s || "");
  return m ? `${m[3]}-${m[2].padStart(2, "0")}-${m[1].padStart(2, "0")}` : "";
}

function daysAgo(n) {
  const d = new Date();
  d.setUTCDate(d.getUTCDate() - n);
  return d.toISOString().slice(0, 10);
}

// Province -> autonomous community code (ISO 3166-2:ES style)
const PROVINCES = {
  "araba": "PV", "alava": "PV", "araba/alava": "PV", "bizkaia": "PV", "vizcaya": "PV", "gipuzkoa": "PV", "guipuzcoa": "PV",
  "barcelona": "CT", "girona": "CT", "gerona": "CT", "lleida": "CT", "lerida": "CT", "tarragona": "CT",
  "avila": "CL", "burgos": "CL", "leon": "CL", "palencia": "CL", "salamanca": "CL", "segovia": "CL", "soria": "CL", "valladolid": "CL", "zamora": "CL",
  "almeria": "AN", "cadiz": "AN", "cordoba": "AN", "granada": "AN", "huelva": "AN", "jaen": "AN", "malaga": "AN", "sevilla": "AN",
  "huesca": "AR", "teruel": "AR", "zaragoza": "AR",
  "asturias": "AS", "illes balears": "IB", "baleares": "IB", "balears": "IB",
  "las palmas": "CN", "santa cruz de tenerife": "CN", "cantabria": "CB",
  "albacete": "CM", "ciudad real": "CM", "cuenca": "CM", "guadalajara": "CM", "toledo": "CM",
  "alicante": "VC", "alacant": "VC", "alicante/alacant": "VC", "castellon": "VC", "castello": "VC", "castellon/castello": "VC", "valencia": "VC", "valencia/valencia": "VC",
  "badajoz": "EX", "caceres": "EX",
  "a coruna": "GA", "la coruna": "GA", "coruna": "GA", "lugo": "GA", "ourense": "GA", "orense": "GA", "pontevedra": "GA",
  "madrid": "MD", "murcia": "MC", "navarra": "NC", "la rioja": "RI", "rioja": "RI", "ceuta": "CE", "melilla": "ML",
};
// "COMUNIDAD AUTÓNOMA DE ..." department names in the BOE
const CCAA_NAMES = {
  "pais vasco": "PV", "euskadi": "PV", "cataluna": "CT", "castilla y leon": "CL", "andalucia": "AN", "aragon": "AR",
  "principado de asturias": "AS", "asturias": "AS", "illes balears": "IB", "canarias": "CN", "cantabria": "CB",
  "castilla-la mancha": "CM", "comunitat valenciana": "VC", "valenciana": "VC", "extremadura": "EX", "galicia": "GA",
  "comunidad de madrid": "MD", "madrid": "MD", "region de murcia": "MC", "murcia": "MC", "comunidad foral de navarra": "NC",
  "navarra": "NC", "la rioja": "RI", "ceuta": "CE", "melilla": "ML",
};
const norm = (s) => (s || "").normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase().trim();
const regionOfProvince = (p) => PROVINCES[norm(p)] || "";
const PROVINCE_KEYS = Object.keys(PROVINCES).sort((a, b) => b.length - a.length);
// Finds a province (or capital city with the same name) mentioned in free text.
function findRegion(text) {
  const t = " " + norm(text).replace(/[^a-z0-9/ ]+/g, " ") + " ";
  for (const k of PROVINCE_KEYS) if (t.includes(" " + k + " ")) return PROVINCES[k];
  return "";
}

// ---------- sources ----------

async function lanbide() {
  // This server drops the connection when the client asks for gzip.
  const bytes = await fetchRaw("https://apps.lanbide.euskadi.net/apps/OF_OFERTAS_ODE_JSON", {
    headers: { "Accept-Encoding": "identity" },
  });
  const text = new TextDecoder("latin1").decode(bytes).trim().replace(/^[^[]*\(|\);?\s*$/g, "");
  const list = JSON.parse(text);
  return list
    .filter((o) => o.codigo && o.desEmpleo)
    .map((o) => {
      const prov = o.provincia === "ARABA/ÁLAVA" ? "Araba/Álava" : titleCase(o.provincia);
      return {
        i: "lb-" + o.codigo,
        s: "lanbide",
        t: cleanTitle(titleCase(o.desEmpleo)),
        d: cleanText(o.desPuesto),
        m: placeName(o.municipio),
        p: prov,
        r: regionOfProvince(o.provincia) || (o.pais && norm(o.pais) !== "espana" ? "XX" : ""),
        f: dmyToIso(o.fecPub),
        u: o.url,
      };
    });
}

function xmlField(block, tag) {
  const m = new RegExp(`<${tag}>([\\s\\S]*?)</${tag}>`).exec(block);
  if (!m) return "";
  return decodeEntities(m[1].replace(/^<!\[CDATA\[|\]\]>$/g, "")).trim();
}

// "PEÓN (REF:PE)" -> "Peón"; also collapses double spaces.
function cleanTitle(t) {
  return (t || "")
    .replace(/\s*\((ref|codi|cod|oferta|n[º°]\s*oferta)[^)]*\)\s*/gi, " ")
    .replace(/[_\s-]+\d{4,6}\s*$/, "")
    .replace(/\s*\(\d{3,}[\w-]*\)\s*/g, " ")
    .replace(/[.,]?\s*Ref\.?\s*$/i, "").replace(/[.,]?\s*Ref\.?\s*[\w-]*\d[\w-]*\s*$/i, "").replace(/\s{2,}/g, " ").trim();
}

// "Disponibilitat de vehicle, Permisos de conduir: b. català (parlat Mitjà, escrit Mitjà), espanyol (…)"
// -> one requirement per line: "Vehicle propi", "Permís de conduir: B", "Idiomes: català (…), espanyol (…)"
function socRequirements(raw) {
  let t = cleanText(raw, 400);
  if (!t) return "";
  const lines = [];
  t = t.replace(/Disponibilitat de vehicle,?\s*/i, () => { lines.push("Disponibilitat de vehicle"); return ""; });
  t = t.replace(/Permisos de conduir:\s*([a-z0-9+ ,]+?)(?:\.\s+|$)/i, (_, c) => {
    lines.push("Permís de conduir: " + c.trim().toUpperCase()); return "";
  });
  const langs = t.match(/(?:[a-zàèéíòóúç]+ \(parlat [^)]*\)(?:,\s*)?)+/i);
  if (langs) { lines.push("Idiomes: " + langs[0].replace(/,\s*$/, "")); t = t.replace(langs[0], ""); }
  t = t.replace(/^[\s.,]+|[\s.,]+$/g, "");
  if (t) lines.push(t);
  return lines.join("\n");
}

// "Experiència 2 anys" -> 24, "Experiència 6 mesos" -> 6, nothing -> 0 (no experience asked).
function experienceMonths(raw) {
  const m = /Experi[eè]ncia\s+(\d+)\s+(anys?|mes(?:os)?)/i.exec(raw || "");
  if (!m) return 0;
  return /^any/i.test(m[2]) ? parseInt(m[1], 10) * 12 : parseInt(m[1], 10);
}

// Job family guessed from the title (Spanish, Catalan and some Basque words). First match wins.
const CATEGORIES = [
  ["it", /informatic|programador|desarroll|desenvolup|software|analista|sistemes|sistemas|devops|ciberseg|data scien|front.?end|back.?end|full.?stack|tecnic.? de suport|soporte tecnico|\bweb\b/],
  ["health", /enfermer|infermer|medic|metge|facultatiu|farmac|fisioter|odonto|dentist|higienista|sanitari|celador|zelador|auxiliar de clinica|auxiliar d.?infermeria|tecnic.? en cures|psicolog|logoped|optic|veterinari|radiolog|matron|llevador/],
  ["social", /dependencia|gerocultor|cuidador|cuidadora|atencio a (les )?persones|atencion a personas|educador.? social|treballador.? social|trabajador.? social|integracio social|integracion social|ajuda a domicili|ayuda a domicilio|serveis a la comunitat|monitor|vetllador|acompany|orientador|insercio|inclusio|prospector|integrador|ocupacio juvenil|empleo juvenil|activitat fisica|actividad fisica|esport|deport|orientacio|orientacion|prospeccio|intermediacio|dinamitzador|dinamizador|convivencia|innovacio social|habitatge|vivienda/],
  ["education", /profesor|professor|docent|maestr|mestre|educador.? infantil|formador|tutor|irakasle|logopeda escolar|tecnic.? (en )?educacio infantil/],
  ["hospitality", /cocin|cuiner|cuina|camarer|cambrer|hostel|restaura|pizz|barra|hotel|recepcionista d.?hotel|pastis|pasteler|ajudant de cuina|friegaplat|rentaplat|sommelier|catering|cafeter/],
  ["cleaning", /limpi|neteja|netejador|garbiketa|lavander|bugader|camarer.? de pis/],
  ["sales", /dependent|vendedor|venedor|comercial|cajer|caixer|reponedor|reposador|tienda|botiga|atencio al client|atencion al cliente|atencio al public|atencion al publico|atencion cliente|atencio client|assessor de servei|taquill|teleoperador|carnicer|carnisser|peixater|pescader|fruiter|panader|forner|charcuter|xarcuter/],
  ["office", /administratiu|administrativ|auxiliar administrati|recepcionista|secretari|comptable|contable|gestor|oficina|recursos humans|recursos humanos|nomines|nominas|economista|jurid|advocat|abogad|lletrat|letrad|marqueting|marketing|seleccio|talent|\\bprl\\b|costes|costos|finques|fincas|comptabilitat|contabilidad|finances|finanzas|administracio|administracion|enquestador|encuestador|adminstrativ|archiv|arxiv|relaciones laborales|relacions laborals|auditor/],
  ["construction", /alban|paleta|encofrad|electricista|fontaner|lampista|pintor|carpinter|fuster|soldador|construcc|obra|instal.?lador|instalador|climatitz|climatiz|enguixador|escayol|cristaller|manteniment d.?edificis|arquitect|enginyer.? de camins|topograf|peon|peo |marmol|marbre|electricitat|electricidad|polivalent|canales pluviales|oficial 1|oficial de 1|serraller|cerrajer|infraestructur/],
  ["transport", /conductor|xofer|chofer|repartid|transportist|camion|autobus|taxista|missatger|mensajer|carretiller|mozo de almacen|mosso de magatzem|magatzem|almacen|logistic|preparador.? de comandes|preparador.? de pedidos/],
  ["industry", /operari|operador.? de maquin|mecanic|montador|muntador|produccio|produccion|envasad|fabric|torner|fresador|matricer|electromecanic|manteniment|mantenimiento|taller|calderer|tecnic.? de qualitat|tecnico de calidad|enginyer|ingenier/],
  ["agriculture", /agricol|agrari|jardiner|ramader|ganader|forestal|temporer|vinya|viña|poda|granja|peo agricola|peon agricola/],
  ["security", /vigilant|seguretat|seguridad|socorrista|escolta|porter|conserje|consergeria/],
];
function categoryOf(title) {
  // "Educador/a Social (H/D)" -> "educador social"
  const t = norm(title).replace(/\((h|m)\/[dmh]\)/g, " ").replace(/\/[a-z]{1,5}\b/g, "").replace(/\s+/g, " ");
  for (const [key, re] of CATEGORIES) if (re.test(t)) return key;
  return "other";
}
const REMOTE = /teletrabajo|teletreball|telelan|remoto|remot\b|en remot|home office|hibrid|h[ií]brid/i;

async function feinaActiva() {
  const bytes = await fetchRaw("https://feinaactiva.gencat.cat/api/offers/offers-xml");
  const xml = new TextDecoder("utf-8").decode(bytes);
  const out = [];
  for (const m of xml.matchAll(/<ad>([\s\S]*?)<\/ad>/g)) {
    const b = m[1];
    if (xmlField(b, "status") && xmlField(b, "status") !== "PUBLISHED") continue;
    const min = xmlField(b, "salaryMin"), max = xmlField(b, "salaryMax");
    const salary = min && max && min !== max ? `${min} – ${max} €` : min || max ? `${min || max} €` : "";
    const req = socRequirements(xmlField(b, "requirements"));
    out.push({
      i: "fa-" + xmlField(b, "id"),
      s: "soc",
      t: cleanTitle(titleCase(xmlField(b, "title"))),
      d: cleanText(xmlField(b, "content"), 1500),
      e: cleanText(xmlField(b, "experience"), 700),
      y: cleanText(xmlField(b, "studies").replace(/[•\t]+/g, " "), 200),
      q: req,
      xm: experienceMonths(xmlField(b, "experience")),
      dz: /^s[ií]/i.test(xmlField(b, "disability")) ? 1 : "",
      c: xmlField(b, "company"),
      m: placeName(xmlField(b, "city")),
      p: titleCase(xmlField(b, "region")),
      r: regionOfProvince(xmlField(b, "region")),
      f: dmyToIso(xmlField(b, "date")),
      u: xmlField(b, "url"),
      k: xmlField(b, "contract"),
      h: xmlField(b, "workingHours"),
      w: salary,
    });
  }
  return out;
}

async function ecyl() {
  const bytes = await fetchRaw(
    "https://analisis.datosabiertos.jcyl.es/api/explore/v2.1/catalog/datasets/ofertas-de-empleo/exports/json"
  );
  const list = JSON.parse(new TextDecoder("utf-8").decode(bytes));
  const since = daysAgo(MAX_AGE_DAYS);
  return list
    .filter((o) => o.identificador && o.titulo && (o.fecha_publicacion || "") >= since)
    .map((o) => {
      const link = /href="([^"]*oficinavirtual[^"]*)"/.exec(o.descripcion || "");
      const desc = cleanText((o.descripcion || "").replace(/<p>\s*Para más información acuda[\s\S]*$/i, ""));
      return {
        i: "cyl-" + o.identificador,
        s: "ecyl",
        t: cleanTitle(titleCase(o.titulo)),
        d: desc,
        m: o.localidad_asset0 || "",
        p: o.provincia === "Otra" ? "" : o.provincia || "",
        r: regionOfProvince(o.provincia) || "CL",
        f: o.fecha_publicacion || "",
        u: link ? decodeEntities(link[1]).replace(/^http:/, "https:") : o.enlace_al_contenido,
      };
    });
}

// BOE section II.B (Oposiciones y concursos): keep new calls, drop lists/corrections.
const BOE_KEEP = /convoca|convocatoria|proceso selectivo|pruebas selectivas|bolsa de (empleo|trabajo)/i;
const BOE_DROP = /admitid|publica la relaci[oó]n|excluid|relaci[oó]n (provisional|definitiva)|aprobad[oa]s|nombra|adjudica|desiert|correcci[oó]n|corrige|modifica|rectifica|aplaza|calificaci|lista (provisional|definitiva)|tribunal calificador|resuelve el concurso|se resuelve/i;

async function boe() {
  const out = [];
  for (let i = 0; i < BOE_DAYS; i++) {
    const date = daysAgo(i);
    const ymd = date.replaceAll("-", "");
    let bytes;
    try {
      bytes = await fetchRaw(`https://www.boe.es/datosabiertos/api/boe/sumario/${ymd}`, {
        headers: { Accept: "application/json" },
        tries: 3,
      });
    } catch (e) {
      console.warn("BOE", ymd, e.message);
      continue;
    }
    if (!bytes) continue; // no BOE that day
    const data = JSON.parse(new TextDecoder("utf-8").decode(bytes))?.data?.sumario;
    for (const diario of [data?.diario].flat().filter(Boolean)) {
      for (const sec of [diario.seccion].flat().filter(Boolean)) {
        if (sec.codigo !== "2B") continue;
        for (const dep of [sec.departamento].flat().filter(Boolean)) {
          const groups = [...[dep.epigrafe].flat().filter(Boolean), dep];
          for (const g of groups) {
            for (const it of [g.item].flat().filter(Boolean)) {
              const title = it.titulo || "";
              if (!BOE_KEEP.test(title) || BOE_DROP.test(title)) continue;
              out.push(boeItem(it, dep.nombre || "", g === dep ? "" : g.nombre || "", date));
            }
          }
        }
      }
    }
  }
  return out;
}

// Bodies whose name doesn't contain a province.
const KNOWN_BODIES = {
  "rey juan carlos": "MD", "carlos iii": "MD", "complutense": "MD", "autonoma de madrid": "MD", "universidad de alcala": "MD",
  "politecnica de madrid": "MD", "educacion a distancia": "ES", "comision nacional": "ES", "universidad de extremadura": "EX",
  "servicio extremeno": "EX", "pais vasco": "PV", "euskal herriko": "PV", "universidad de deusto": "PV", "pompeu fabra": "CT",
  "autonoma de barcelona": "CT", "rovira i virgili": "CT", "universidad de cantabria": "CB", "universidad de oviedo": "AS",
  "miguel hernandez": "VC", "jaume i": "VC", "pablo de olavide": "AN", "universidad de la laguna": "CN", "illes balears": "IB",
  "castilla-la mancha": "CM", "castilla la mancha": "CM", "santiago de compostela": "GA", "universidad publica de navarra": "NC",
  "servicio madrileno": "MD", "servicio andaluz": "AN", "osakidetza": "PV", "servicio gallego": "GA", "servicio canario": "CN",
};

function boeItem(it, dept, group, date) {
  const t = it.titulo;
  let body = "", place = "", province = "", region = "";
  const local = /(?:del|de la|de) ((?:Ayuntamiento|Diputaci[oó]n|Consell|Cabildo|Mancomunidad|Comarca|Consorcio|Junta Vecinal|Entidad|Agrupaci[oó]n|Concello|Ajuntament|Diputación Foral|Organismo|Instituto|Patronato|Fundaci[oó]n)[^,]*?)(?: \(([^)]+)\))?,/i.exec(t);
  if (local) {
    body = local[1].trim();
    province = (local[2] || "").trim();
    const town = /^(?:Ayuntamiento|Ajuntament|Concello) de (.+)$/i.exec(body);
    if (town) place = town[1];
  } else {
    const org = /, (?:de|del|de la) ((?:Universidad|Presidencia|Subsecretar[ií]a|Secretar[ií]a|Direcci[oó]n|Agencia|Consejer[ií]a|Departamento|Servicio|Instituto|Consejo|Mutualidad|Tribunal|Fiscal[ií]a|Comisi[oó]n|Ente|Organismo|Autoridad|Centro)[^,]*?)(?:,| por )/i.exec(t);
    body = org ? org[1].trim() : "";
  }
  if (province) region = regionOfProvince(province) || regionOfProvince(province.split("/")[0]);
  const ccaa = /COMUNIDAD (?:AUT[OÓ]NOMA|FORAL) DE (.+)|^(PRINCIPADO DE ASTURIAS|ILLES BALEARS|COMUNITAT VALENCIANA|REGI[OÓ]N DE MURCIA)/i.exec(dept);
  if (!region && ccaa) region = CCAA_NAMES[norm(ccaa[1] || ccaa[2])] || "";
  let scope = /^MINISTERIO|^CORTES|^TRIBUNAL|^CONSEJO|^JUNTA ELECTORAL|^BANCO DE ESPA/i.test(dept) ? "ES" : "";
  if (!region && !scope) {
    const known = Object.entries(KNOWN_BODIES).find(([k]) => norm(t).includes(k));
    if (known) region = known[1];
  }
  if (region === "ES") { scope = "ES"; region = ""; }
  if (!region && !scope) region = findRegion(body) || findRegion(t.replace(/^Resoluci[oó]n de \d+ de \w+ de \d{4},?/i, ""));
  if (!local && scope) body = titleCase(dept);
  const id = /id=(BOE-[A-Z]-\d{4}-\d+)/.exec(it.url_html || "")?.[1] || it.identificador;
  return {
    i: "boe-" + id,
    s: "boe",
    t: shortBoeTitle(t),
    d: t,
    c: body || titleCase(dept),
    g: group,
    m: place,
    p: province,
    r: region || scope,
    f: date,
    u: it.url_html || `https://www.boe.es/diario_boe/txt.php?id=${id}`,
    x: it.url_pdf?.texto || it.url_pdf || "",
  };
}

// "Resolución de 4 de diciembre de 2026, del Ayuntamiento de X, referente a la convocatoria para proveer
// una plaza." -> "Convocatoria para proveer una plaza." (the full title stays in the description)
function shortBoeTitle(t) {
  const m = /,\s*(?:por la que|por el que|por las que|por los que|referente a|relativa a|relativo a|sobre)\s+(?:se\s+)?(.+)$/i.exec(t);
  if (!m) return t;
  let s = m[1].trim().replace(/^la\s+|^el\s+/i, "");
  s = s.charAt(0).toUpperCase() + s.slice(1);
  return s.length >= 12 ? s : t;
}

// Open Data Euskadi – public-sector job calls collected by the IVAP (Basque and some other administrations).
// Only calls whose application deadline has not passed.
async function euskadiPublic() {
  const bytes = await fetchRaw("https://opendata.euskadi.eus/contenidos/ds_rrhh/empleo_publico_otras_ope/opendata/ofertas.json");
  const list = JSON.parse(new TextDecoder("utf-8").decode(bytes));
  const today = new Date().toISOString().slice(0, 10);
  const PV = { "bizkaia": "Bizkaia", "gipuzkoa": "Gipuzkoa", "alava": "Araba/Álava", "araba": "Araba/Álava", "araba/alava": "Araba/Álava" };
  return list
    .map((o) => ({ o, start: dmyToIso(o.rrhhStartDate), end: dmyToIso(o.rrhhEndDate) }))
    .filter(({ o, start, end }) => o.documentName && end && end >= today && start)
    .map(({ o, start, end }) => {
      const terr = norm(o.rrhhTerritory).replace(/^comunidad autonoma (de|del) /, "").replace(/^comunidad foral de /, "");
      const prov = PV[terr] || PV[norm(o.territory)] || "";
      const region = prov || terr === "pais vasco" ? "PV" : CCAA_NAMES[terr] || CCAA_NAMES[norm(o.rrhhTerritory)] || findRegion(o.rrhhSponsor) || "";
      const vac = parseInt(o.rrhhVacancies, 10);
      const rules = /href="([^"]+)"/.exec(o.rrhhRules || "")?.[1] || "";
      const desc = [cleanText(o.documentDescription), vac > 0 ? `Plazas: ${vac}` : ""].filter(Boolean).join("\n\n");
      const id =
        /contenidos\/empleo_publico\/([^/]+)\//.exec(o.physicalUrl || o.dataXML || "")?.[1] ||
        /empleo_publico\/([^/]+)\/web/.exec(o.friendlyUrl || "")?.[1] ||
        norm(o.documentName + "-" + o.rrhhSponsor + "-" + o.rrhhEndDate).replace(/[^a-z0-9]+/g, "-").slice(0, 80);
      return {
        i: "eus-" + id,
        s: "euskadi",
        t: cleanTitle(o.documentName.replace(/\.$/, "")),
        d: desc,
        c: titleCase(o.rrhhSponsor),
        g: o.rrhhType || "",
        m: o.municipality || "",
        p: prov,
        r: region,
        f: start > today ? today : start,
        z: end,
        u: o.friendlyUrl || o.physicalUrl,
        x: rules.startsWith("http") ? rules.replace(/^http:/, "https:") : "",
      };
    });
}

// ---------- main ----------

const SOURCES = {
  lanbide: {
    name: "Open Data Euskadi – Ofertas de empleo",
    dataset: "https://opendata.euskadi.eus/catalogo/-/ofertas-de-empleo-de-lanbide/",
    licence: "CC BY 4.0",
    licenceUrl: "https://creativecommons.org/licenses/by/4.0/",
    region: "PV",
  },
  soc: {
    name: "Servei Públic d'Ocupació de Catalunya (SOC) – Feina Activa",
    dataset: "https://analisi.transparenciacatalunya.cat/Treball/Portal-Feina-Activa-Ofertes-de-feina/32kr-h32h",
    licence: "Llicència oberta d'ús d'informació – Catalunya",
    licenceUrl: "https://web.gencat.cat/ca/menu-ajuda/ajuda/avis_legal/",
    region: "CT",
  },
  ecyl: {
    name: "Servicio Público de Empleo de Castilla y León (ECYL)",
    dataset: "https://datosabiertos.jcyl.es/web/jcyl/set/es/empleo/ofertas-empleo/1284354353012",
    licence: "CC BY 4.0",
    licenceUrl: "https://creativecommons.org/licenses/by/4.0/",
    region: "CL",
  },
  euskadi: {
    name: "Open Data Euskadi – Empleo público (IVAP)",
    dataset: "https://opendata.euskadi.eus/catalogo/-/empleo-publico-otras-ope/",
    licence: "CC BY 4.0",
    licenceUrl: "https://creativecommons.org/licenses/by/4.0/",
    region: "PV",
  },
  boe: {
    name: "Boletín Oficial del Estado (BOE) – Oposiciones y concursos",
    dataset: "https://www.boe.es/datosabiertos/",
    licence: "Reutilización libre citando la fuente",
    licenceUrl: "https://www.boe.es/informacion/aviso_legal/index.php#reutilizacion",
    region: "",
  },
};

async function run(name, fn) {
  const t0 = Date.now();
  try {
    const items = await fn();
    console.log(`${name}: ${items.length} items (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
    return { ok: true, items };
  } catch (e) {
    console.error(`${name}: FAILED – ${e.message}`);
    return { ok: false, items: [], error: e.message };
  }
}

const [lb, fa, cyl, bo, eus] = await Promise.all([
  run("lanbide", lanbide),
  run("soc", feinaActiva),
  run("ecyl", ecyl),
  run("boe", boe),
  run("euskadi", euskadiPublic),
]);

// If a source is down today, keep yesterday's offers from the published files
// (PREV_BASE = base URL of the live data, e.g. https://example.pages.dev/v1/).
const PREV_BASE = process.env.PREV_BASE;
let prevMeta = null;
if (PREV_BASE) {
  const prev = {};
  try {
    const b = await fetchRaw(PREV_BASE + "meta.json", { tries: 2 });
    prevMeta = b ? JSON.parse(new TextDecoder().decode(b)) : null;
  } catch (e) {
    console.warn("previous meta.json", e.message);
  }
  for (const file of ["jobs.json", "public.json"]) {
    try {
      const b = await fetchRaw(PREV_BASE + file, { tries: 2 });
      prev[file] = b ? JSON.parse(new TextDecoder().decode(b)).items || [] : [];
    } catch (e) {
      console.warn("previous", file, e.message);
      prev[file] = [];
    }
  }
  for (const [name, r, file] of [["lanbide", lb, "jobs.json"], ["soc", fa, "jobs.json"], ["ecyl", cyl, "jobs.json"], ["boe", bo, "public.json"], ["euskadi", eus, "public.json"]]) {
    if (r.ok) continue;
    // Old copies still age out: offers past MAX_AGE_DAYS and calls whose deadline has passed are dropped.
    const since = daysAgo(MAX_AGE_DAYS), today = daysAgo(0);
    r.items = prev[file].filter((x) => x.s === name && (x.f || "") >= since && (!x.z || x.z >= today));
    r.stale = r.items.length > 0;
    console.log(`${name}: reusing ${r.items.length} items from the previous build`);
  }
}

const byDateDesc =(a, b) => (b.f || "").localeCompare(a.f || "") || a.i.localeCompare(b.i);
const dedupe = (arr) => [...new Map(arr.map((x) => [x.i, x])).values()];
// Only web links reach the app (the feeds are third-party data).
const safeUrl = (u) => (/^https?:\/\/[^\s]+$/i.test(u || "") ? u : "");
const strip = (o) =>
  Object.fromEntries(
    Object.entries({ ...o, u: safeUrl(o.u), x: safeUrl(o.x) }).filter(([, v]) => v !== "" && v != null),
  );

// Newest first; within the same day, alternate sources so one region does not fill the top of the list.
function mixByDay(items) {
  const byDay = new Map();
  for (const it of items.sort(byDateDesc)) {
    if (!byDay.has(it.f)) byDay.set(it.f, new Map());
    const src = byDay.get(it.f);
    if (!src.has(it.s)) src.set(it.s, []);
    src.get(it.s).push(it);
  }
  const out = [];
  for (const src of byDay.values()) {
    const lists = [...src.values()];
    for (let i = 0; lists.some((l) => i < l.length); i++) for (const l of lists) if (i < l.length) out.push(l[i]);
  }
  return out;
}
const jobs = mixByDay(dedupe([...lb.items, ...fa.items, ...cyl.items]))
  .map((x) => ({ ...x, cat: categoryOf(x.t), rw: REMOTE.test(x.t + " " + (x.d || "")) ? 1 : "" }))
  .map(strip);
const pub = mixByDay(dedupe([...eus.items, ...bo.items])).map(strip);
const updated = new Date().toISOString();

const results = { lanbide: lb, soc: fa, ecyl: cyl, boe: bo, euskadi: eus };
const meta = {
  updated,
  sources: Object.entries(SOURCES).map(([id, s]) => ({
    id,
    ...s,
    ok: results[id].ok,
    stale: !!results[id].stale,
    count: results[id].items.length,
    // When this source last answered; lets the app say how old reused data is.
    lastOk: results[id].ok ? updated : prevMeta?.sources?.find((p) => p.id === id)?.lastOk || "",
  })),
};

// Refuse to publish an obviously broken build (every private source failed).
if (!lb.ok && !fa.ok && !cyl.ok) {
  console.error("All job sources failed; not writing output.");
  process.exit(1);
}

const dir = join(OUT, "v1");
await mkdir(dir, { recursive: true });
await writeFile(join(dir, "jobs.json"), JSON.stringify({ updated, items: jobs }));
await writeFile(join(dir, "public.json"), JSON.stringify({ updated, items: pub }));
await writeFile(join(dir, "meta.json"), JSON.stringify(meta, null, 1));
console.log(`wrote ${jobs.length} jobs, ${pub.length} public calls to ${dir}`);
