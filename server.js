// Backend v2.7 de subidas para la web de dramas (Render, plan gratis).
// - Recibe un video MP4 + su miniatura y los sube a Archive.org con la API S3.
// - SUBIDA EN SEGUNDO PLANO (v2.7): el telefono sube el archivo al
//   servidor y recibe respuesta ENSEGUIDA (202, "recibido"); el servidor
//   sube el video a Archive.org en segundo plano y la web sondea el
//   estado con GET /upload/estado/:identifier hasta que queda "listo".
//   Asi la peticion no tiene que aguantar minutos abierta, que era lo
//   que tumbaba las subidas con error de red aunque el servidor estaba
//   despierto. Los archivos van a DISCO (no a memoria): un video grande
//   en RAM podia matar la instancia gratis de 512 MB.
// - Firebase Auth: el admin puede subir y eliminar; un publicador
//   autorizado por el admin tambien puede subir, pero NO eliminar
//   (token + permiso admin:true o publisher:true).
// - El admin autoriza publicadores por correo (POST /admin/autorizar);
//   el publicador primero crea su cuenta en la web, y el admin lo
//   autoriza. Revocar con POST /admin/revocar.
// - Cada drama subido guarda quien lo subio (subidoPor: correo).
// - Firebase Realtime Database: contador de vistas por video + lista de dramas.
// Las claves NUNCA van en este codigo: se leen de las variables de entorno
// en el panel de Render (ARCHIVE_ACCESS_KEY, ARCHIVE_SECRET_KEY,
// FIREBASE_SERVICE_ACCOUNT, FIREBASE_DATABASE_URL, ADMIN_SETUP_SECRET).
// Si Firebase no esta configurado, el backend igual sube a Archive.org y
// el contador devuelve un error claro en espanol (no se cae el servidor).
// Los videos NO viven aqui: viven en Archive.org y se reproducen directo
// desde ahi, asi que aunque Render se duerma 15 min sin uso, los videos
// se siguen viendo sin interrupcion.

const express = require('express');
const cors = require('cors');
const multer = require('multer');
const fs = require('fs');
const os = require('os');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 10000;

// Solo la web de dramas puede llamar al backend. Cambia el * por tu
// dominio cuando publiques la web, por ejemplo: https://tudominio.com
app.use(cors({ origin: '*' }));
app.use(express.json());

// Archivos a DISCO (carpeta temporal), maximo 500 MB por video.
// Antes iban a memoria (memoryStorage): un video grande en RAM podia
// matar la instancia gratis de Render (512 MB). Se borran cuando el
// trabajo en segundo plano termina, suba bien o mal.
const upload = multer({
  storage: multer.diskStorage({
    destination: (req, file, cb) => cb(null, os.tmpdir()),
    filename: (req, file, cb) => cb(null, 'drama-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8) + path.extname(file.originalname || '')),
  }),
  limits: { fileSize: 500 * 1024 * 1024 },
});

const ARCHIVE_S3 = 'https://s3.us.archive.org';

// ---------- Firebase (opcional: si no hay credenciales, sigue sin el) ----------
let fbAdmin = null;
let fbDb = null;

function parseServiceAccount(raw) {
  const t = String(raw).trim();
  try {
    return JSON.parse(t);
  } catch (e1) {
    // Tolerar pegados que pierden la llave de apertura/cierre
    // (pasa al copiar desde el telefono: el valor empieza en "type").
    let fixed = t;
    if (!fixed.startsWith('{')) fixed = '{' + fixed;
    if (!fixed.endsWith('}')) fixed = fixed + '}';
    return JSON.parse(fixed); // si esto falla, se usa el error original
  }
}

function initFirebase() {
  const json = process.env.FIREBASE_SERVICE_ACCOUNT;
  const dbUrl = process.env.FIREBASE_DATABASE_URL;
  if (!json || !dbUrl) return; // sin Firebase: subir sigue funcionando
  try {
    fbAdmin = require('firebase-admin');
    const serviceAccount = parseServiceAccount(json);
    fbAdmin.initializeApp({
      credential: fbAdmin.credential.cert(serviceAccount),
      databaseURL: dbUrl,
    });
    fbDb = fbAdmin.database();
    console.log('Firebase conectado (Auth + Realtime Database).');
  } catch (err) {
    fbAdmin = null;
    fbDb = null;
    console.error('Firebase no se pudo iniciar, sigo sin el:', err.message);
  }
}
initFirebase();

function firebaseListo() {
  return Boolean(fbAdmin && fbDb);
}

// ---------- Archive.org ----------
function archiveAuth() {
  const access = process.env.ARCHIVE_ACCESS_KEY;
  const secret = process.env.ARCHIVE_SECRET_KEY;
  if (!access || !secret) return null;
  return 'LOW ' + access + ':' + secret;
}

function slugify(text) {
  return String(text || '')
    .toLowerCase()
    .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 80) || 'drama-sin-titulo';
}

// Sube UN archivo a Archive.org LEYENDOLO DEL DISCO (stream), sin
// cargarlo entero en memoria. Necesita duplex:'half' (fetch de Node).
async function putFileToArchive(identifier, filename, filePath, fileSize, contentType, isFirstFile, title) {
  const headers = {
    Authorization: archiveAuth(),
    'Content-Type': contentType,
    'Content-Length': String(fileSize),
  };
  if (isFirstFile) {
    headers['x-archive-auto-make-bucket'] = '1';
    if (title) headers['x-archive-meta-title'] = encodeURIComponent(title);
    headers['x-archive-meta-mediatype'] = 'movies';
    headers['x-archive-meta-collection'] = 'opensource_movies';
  }
  const res = await fetch(`${ARCHIVE_S3}/${identifier}/${encodeURIComponent(filename)}`, {
    method: 'PUT',
    headers,
    body: fs.createReadStream(filePath),
    duplex: 'half',
  });
  if (!res.ok) {
    const body = await res.text().catch(() => '');
    throw new Error(`Archive.org rechazo ${filename}: HTTP ${res.status} ${body.slice(0, 200)}`);
  }
}

// ---------- Subida en segundo plano ----------
// El telefono sube el archivo y recibe 202 enseguida; este trabajo
// sube el video a Archive.org y guarda la ficha, y va apuntando el
// estado en Realtime Database (nodo "subidas/{identifier}") para que
// la web lo sondee con GET /upload/estado/:identifier.
// Estados: recibido -> subiendo -> listo | error.
async function procesarSubida(job) {
  const { identifier, title, videoName, posterName, videoPath, videoSize, posterPath, posterSize, posterMime, videoUrl, posterUrl, subidoPor } = job;
  const ponerEstado = async (parche) => {
    if (!fbDb) return;
    try { await fbDb.ref('subidas/' + identifier).update(parche); } catch (e) { console.error('No se pudo guardar el estado de la subida:', e.message); }
  };
  let videoEnArchive = false;
  try {
    await ponerEstado({ estado: 'subiendo', video_url: videoUrl, poster_url: posterUrl });
    await putFileToArchive(identifier, videoName, videoPath, videoSize, 'video/mp4', true, title);
    videoEnArchive = true;
    if (posterPath && posterName) {
      await putFileToArchive(identifier, posterName, posterPath, posterSize, posterMime || 'image/jpeg', false);
    }

    // Guardar la ficha del drama en Realtime Database (si Firebase esta listo).
    // Se reintenta 3 veces: si el registro falla, el estado queda en
    // "error" CON las URLs, para que la web lo registre sola con
    // /admin/registrar (o avise con el identificador).
    let guardadoEnFirebase = false;
    let errorGuardado = null;
    if (fbDb) {
      for (let intento = 1; intento <= 3 && !guardadoEnFirebase; intento++) {
        try {
          await fbDb.ref('videos/' + identifier).set({
            title,
            identifier,
            video_url: videoUrl,
            poster_url: posterUrl,
            createdAt: Date.now(),
            vistas: 0,
            subidoPor: subidoPor || null,
          });
          guardadoEnFirebase = true;
          // Si este identificador estaba bloqueado por un borrado anterior,
          // al volver a publicarlo se quita el bloqueo.
          await fbDb.ref('eliminados/' + identifier).remove();
        } catch (e) {
          errorGuardado = e.message;
          console.error(`No se pudo guardar en Firebase (intento ${intento}/3):`, e.message);
          if (intento < 3) await new Promise((r) => setTimeout(r, 1000));
        }
      }
    } else {
      errorGuardado = 'Firebase no esta configurado en el backend.';
    }
    if (!guardadoEnFirebase) {
      await ponerEstado({
        estado: 'error',
        video_url: videoUrl,
        poster_url: posterUrl,
        error: 'El video subio a Archive.org pero no se pudo registrar en la lista. Vuelve a intentarlo con el mismo identificador, o registralo desde el panel con "Registrar video ya subido". Detalle: ' + errorGuardado,
      });
      return;
    }
    await ponerEstado({ estado: 'listo', video_url: videoUrl, poster_url: posterUrl });
  } catch (err) {
    console.error('Error en subida en segundo plano:', err.message);
    await ponerEstado({
      estado: 'error',
      // Solo se incluyen las URLs si el video SI llego a Archive.org,
      // para que la web pueda registrarlo; si fallo antes, no.
      video_url: videoEnArchive ? videoUrl : null,
      poster_url: videoEnArchive ? posterUrl : null,
      error: err.message,
    });
  } finally {
    // Borrar los temporales del disco, suba bien o mal.
    for (const p of [videoPath, posterPath]) {
      if (!p) continue;
      try { await fs.promises.unlink(p); } catch (_) {}
    }
  }
}

// ---------- Admin (Firebase Auth) ----------
async function requireAdmin(req, res, next) {
  if (!fbAdmin) {
    return res.status(503).json({
      ok: false,
      error: 'Firebase no esta configurado en el backend. Pon FIREBASE_SERVICE_ACCOUNT y FIREBASE_DATABASE_URL en Environment en Render y redeploya.',
    });
  }
  const header = req.headers.authorization || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  if (!token) {
    return res.status(401).json({ ok: false, error: 'Falta el token de admin. Inicia sesion como admin en la web primero.' });
  }
  try {
    const decoded = await fbAdmin.auth().verifyIdToken(token);
    if (!decoded.admin) {
      return res.status(403).json({ ok: false, error: 'Esta cuenta no es admin.' });
    }
    req.adminUser = decoded;
    next();
  } catch (err) {
    return res.status(401).json({ ok: false, error: 'Token invalido o vencido. Vuelve a iniciar sesion como admin.' });
  }
}

// ---------- Publicador (Firebase Auth) ----------
// El publicador PUEDE SUBIR dramas, pero NO eliminar ni autorizar.
// Lo autoriza el admin por correo (POST /admin/autorizar). El permiso
// vive en el token como claim publisher:true; al autorizar o revocar,
// el usuario tiene que entrar de nuevo para que su token lo traiga.
async function requirePublicador(req, res, next) {
  if (!fbAdmin) {
    return res.status(503).json({
      ok: false,
      error: 'Firebase no esta configurado en el backend. Pon FIREBASE_SERVICE_ACCOUNT y FIREBASE_DATABASE_URL en Environment en Render y redeploya.',
    });
  }
  const header = req.headers.authorization || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  if (!token) {
    return res.status(401).json({ ok: false, error: 'Falta el token. Inicia sesion en la web primero.' });
  }
  try {
    const decoded = await fbAdmin.auth().verifyIdToken(token);
    if (!decoded.admin && !decoded.publisher) {
      return res.status(403).json({ ok: false, error: 'Esta cuenta no tiene permiso para subir. Pidele al admin que te autorice como publicador.' });
    }
    req.authUser = decoded;
    next();
  } catch (err) {
    return res.status(401).json({ ok: false, error: 'Token invalido o vencido. Vuelve a iniciar sesion.' });
  }
}

// ---------- Rutas publicas ----------
app.get('/', (req, res) => {
  res.json({ ok: true, servicio: 'drama-upload-backend', estado: 'vivo', version: '2.7.0' });
});

app.get('/health', (req, res) => {
  res.json({
    ok: true,
    claves_configuradas: Boolean(archiveAuth()),
    firebase_configurado: firebaseListo(),
  });
});

// POST /admin/reclamar — REGLA: el primer usuario que reclama el puesto
// es el admin de la web, y despues nadie mas puede ser admin.
// No usa secreto ni comando: el usuario entra con su correo y contrasena
// (Firebase Auth) y reclama ser admin desde la web. La primera vez que
// alguien lo hace, gana el puesto; los demas reciben un 403.
// El puesto se reclama con una transaccion atomica en Realtime Database
// (meta/adminUid), asi que ni dos personas a la vez pueden ganarlo.
app.post('/admin/reclamar', async (req, res) => {
  if (!fbAdmin || !fbDb) {
    return res.status(503).json({ ok: false, error: 'Firebase no esta configurado en el backend.' });
  }
  const header = req.headers.authorization || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  if (!token) {
    return res.status(401).json({ ok: false, error: 'Falta el token. Inicia sesion primero.' });
  }
  try {
    const decoded = await fbAdmin.auth().verifyIdToken(token);
    const uid = decoded.uid;
    if (decoded.admin) {
      return res.json({ ok: true, admin: true, mensaje: 'Esta cuenta ya es admin.' });
    }
    const ref = fbDb.ref('meta/adminUid');
    const result = await ref.transaction((actual) => (actual ? undefined : uid));
    if (!result.committed) {
      return res.status(403).json({ ok: false, error: 'Ya existe un admin. Nadie mas puede ser admin.' });
    }
    try {
      await fbAdmin.auth().setCustomUserClaims(uid, { admin: true });
    } catch (e) {
      await ref.set(null); // liberar el puesto si fallo
      throw e;
    }
    res.json({ ok: true, admin: true, mensaje: 'Eres el primer admin de la web. Nadie mas podra ser admin.' });
  } catch (err) {
    console.error('Error en /admin/reclamar:', err.message);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// POST /admin/promote — convierte un usuario de Firebase Auth en admin.
// Se usa UNA sola vez: { email, setupSecret }. Despues borra
// ADMIN_SETUP_SECRET de Render y redeploya para que nadie mas lo use.
app.post('/admin/promote', async (req, res) => {
  if (!fbAdmin) {
    return res.status(503).json({ ok: false, error: 'Firebase no esta configurado en el backend.' });
  }
  const { email, setupSecret } = req.body || {};
  if (!process.env.ADMIN_SETUP_SECRET || setupSecret !== process.env.ADMIN_SETUP_SECRET) {
    return res.status(403).json({ ok: false, error: 'Secreto de configuracion incorrecto.' });
  }
  if (!email) {
    return res.status(400).json({ ok: false, error: 'Falta el correo del usuario.' });
  }
  try {
    const user = await fbAdmin.auth().getUserByEmail(String(email).trim());
    await fbAdmin.auth().setCustomUserClaims(user.uid, { admin: true });
    res.json({ ok: true, mensaje: `${email} ya es admin. Borra ADMIN_SETUP_SECRET de Render y redeploya.` });
  } catch (err) {
    res.status(404).json({ ok: false, error: 'No existe un usuario con ese correo en Firebase Auth. Crealo primero en la consola de Firebase (Authentication -> Add user).' });
  }
});

// POST /admin/autorizar — SOLO ADMIN. Da permiso de PUBLICAR a un
// usuario que ya creo su cuenta en la web: { email }.
// El publicador puede subir dramas, pero NO eliminar ni autorizar.
// Se guarda como claim publisher:true (se conservan sus permisos
// anteriores). El usuario tiene que entrar de nuevo en la web para
// que su token traiga el permiso.
app.post('/admin/autorizar', requireAdmin, async (req, res) => {
  const email = String((req.body || {}).email || '').trim();
  if (!email) {
    return res.status(400).json({ ok: false, error: 'Falta el correo del publicador.' });
  }
  try {
    const user = await fbAdmin.auth().getUserByEmail(email);
    const claims = Object.assign({}, user.customClaims || {});
    claims.publisher = true;
    await fbAdmin.auth().setCustomUserClaims(user.uid, claims);
    res.json({ ok: true, email, mensaje: `${email} ya puede publicar dramas. Dile que cierre la pagina y entre de nuevo para que le aparezca el formulario de subida.` });
  } catch (err) {
    res.status(404).json({ ok: false, error: `No existe un usuario con el correo ${email}. Tiene que crear su cuenta primero en la web (boton Admin -> Crear tu cuenta).` });
  }
});

// POST /admin/revocar — SOLO ADMIN. Quita el permiso de publicar:
// { email }. El usuario deja de poder subir (sus videos ya
// publicados siguen en la web).
app.post('/admin/revocar', requireAdmin, async (req, res) => {
  const email = String((req.body || {}).email || '').trim();
  if (!email) {
    return res.status(400).json({ ok: false, error: 'Falta el correo del publicador.' });
  }
  try {
    const user = await fbAdmin.auth().getUserByEmail(email);
    const claims = Object.assign({}, user.customClaims || {});
    delete claims.publisher;
    await fbAdmin.auth().setCustomUserClaims(user.uid, claims);
    res.json({ ok: true, email, mensaje: `${email} ya no puede publicar dramas.` });
  } catch (err) {
    res.status(404).json({ ok: false, error: `No existe un usuario con el correo ${email}.` });
  }
});

// POST /upload (ADMIN O PUBLICADOR) — multipart/form-data
// Campos: video (archivo .mp4, obligatorio), poster (imagen, opcional),
// title (texto), identifier (texto, opcional; si no viene, se crea del titulo).
// Responde 202 ENSEGUIDA, en cuanto el archivo llega al servidor:
// { ok:true, estado:'recibido', identifier, title }. La subida a
// Archive.org y el registro en la lista pasan en segundo plano
// (procesarSubida) y la web sondea GET /upload/estado/:identifier
// hasta que queda "listo" o "error". Asi la peticion no tiene que
// aguantar minutos abierta: eso era lo que tumbaba las subidas con
// error de red aunque el servidor estaba despierto.
app.post('/upload', requirePublicador, upload.fields([
  { name: 'video', maxCount: 1 },
  { name: 'poster', maxCount: 1 },
]), async (req, res) => {
  const video = req.files && req.files.video && req.files.video[0];
  const poster = req.files && req.files.poster && req.files.poster[0];
  const borrarTmp = () => {
    for (const f of [video, poster]) {
      if (!f || !f.path) continue;
      try { fs.unlinkSync(f.path); } catch (_) {}
    }
  };
  try {
    if (!archiveAuth()) {
      borrarTmp();
      return res.status(500).json({
        ok: false,
        error: 'Faltan las claves de Archive.org en Render (ARCHIVE_ACCESS_KEY y ARCHIVE_SECRET_KEY). Ponlas en Environment en el panel de Render y redeploya.',
      });
    }
    if (!video) {
      borrarTmp();
      return res.status(400).json({ ok: false, error: 'Falta el archivo de video (campo "video").' });
    }
    const title = (req.body.title || video.originalname || 'Drama sin titulo').trim();
    const identifier = slugify(req.body.identifier || title);
    // Archive.org pide identificadores de minimo 5 caracteres
    // (su regex es ^[a-zA-Z0-9][a-zA-Z0-9_.-]{4,100}$): uno mas corto
    // devuelve HTTP 400 InvalidBucketName. Se avisa en espanol claro
    // ANTES de subir nada, para no devolver el XML crudo de Archive.org.
    if (identifier.length < 5) {
      borrarTmp();
      return res.status(400).json({
        ok: false,
        error: `El identificador "${identifier}" es muy corto: Archive.org pide mínimo 5 caracteres. Déjalo vacío para que se genere solo del título, o escribe uno más largo (por ejemplo, "${identifier}-2026").`,
      });
    }
    // Si el identificador ya existe y esta desconectado (dark),
    // Archive.org lo rechaza con 403. Se avisa antes de subir.
    try {
      const existeRes = await fetch(`https://archive.org/metadata/${identifier}`);
      if (existeRes.ok) {
        const metaExiste = await existeRes.json();
        if (metaExiste && metaExiste.is_dark) {
          borrarTmp();
          return res.status(400).json({
            ok: false,
            error: `El identificador "${identifier}" ya existe en Archive.org y está desconectado. Usa otro identificador único (por ejemplo, "${identifier}-tufy-2026").`,
          });
        }
      }
    } catch (_) {
      // Si no se pudo comprobar, se sigue: Archive.org decidira.
    }
    const videoName = slugify(title) + '.mp4';
    const posterName = poster
      ? slugify(title) + '-poster' + (poster.originalname.match(/\.(jpg|jpeg|png|webp)$/i)?.[0].toLowerCase() || '.jpg')
      : null;
    const videoUrl = `https://archive.org/download/${identifier}/${videoName}`;
    const posterUrl = posterName ? `https://archive.org/download/${identifier}/${posterName}` : null;
    const subidoPor = (req.authUser && req.authUser.email) || null;

    // Apuntar el trabajo como "recibido" (si hay Firebase) y responder YA.
    if (fbDb) {
      try {
        await fbDb.ref('subidas/' + identifier).set({
          identifier,
          title,
          estado: 'recibido',
          video_url: null,
          poster_url: null,
          subidoPor,
          createdAt: Date.now(),
        });
      } catch (e) { console.error('No se pudo apuntar la subida:', e.message); }
    }
    res.status(202).json({
      ok: true,
      estado: 'recibido',
      identifier,
      title,
      mensaje: 'Video recibido. Subiendo a Archive.org en segundo plano; no cierres la página hasta que diga que quedó listo.',
    });
    // Trabajo en segundo plano (sin await: la respuesta ya salio).
    procesarSubida({
      identifier,
      title,
      videoName,
      posterName,
      videoPath: video.path,
      videoSize: video.size,
      posterPath: poster ? poster.path : null,
      posterSize: poster ? poster.size : 0,
      posterMime: poster ? poster.mimetype : null,
      videoUrl,
      posterUrl,
      subidoPor,
    }).catch((err) => console.error('Error en subida en segundo plano:', err.message));
  } catch (err) {
    borrarTmp();
    console.error('Error en /upload:', err.message);
    if (!res.headersSent) res.status(500).json({ ok: false, error: err.message });
  }
});

// GET /upload/estado/:identifier — estado de una subida en segundo plano.
// Publico (solo trae estado, titulo y URLs): { ok, estado, identifier,
// title, video_url, poster_url, error? }. Estados: recibido, subiendo,
// listo, error. Si la subida es mas vieja de 10 minutos y sigue en
// "recibido"/"subiendo", el servidor probablemente se reinicio a mitad
// del trabajo: hay que subir de nuevo.
app.get('/upload/estado/:identifier', async (req, res) => {
  if (!fbDb) {
    return res.status(503).json({ ok: false, error: 'El estado necesita Firebase. Pon FIREBASE_SERVICE_ACCOUNT y FIREBASE_DATABASE_URL en Environment en Render y redeploya.' });
  }
  try {
    const snap = await fbDb.ref('subidas/' + slugify(req.params.identifier)).once('value');
    const v = snap.val();
    if (!v) return res.status(404).json({ ok: false, error: 'No hay ninguna subida con ese identificador.' });
    res.json({ ok: true, ...v });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// POST /admin/registrar — registra en la lista un video que YA subio a
// Archive.org pero no quedo guardado en la lista (por ejemplo, porque el
// registro fallo una vez). No vuelve a subir el archivo: lee los archivos
// del item en Archive.org, toma el MP4 y el poster, y guarda la ficha.
// Solo admin. Body JSON: { identifier, title }.
app.post('/admin/registrar', requireAdmin, async (req, res) => {
  try {
    const identifier = slugify(req.body.identifier || '');
    const title = (req.body.title || identifier).trim();
    if (!identifier) {
      return res.status(400).json({ ok: false, error: 'Falta el identificador del video en Archive.org.' });
    }
    const metaRes = await fetch(`https://archive.org/metadata/${identifier}`);
    if (!metaRes.ok) {
      return res.status(404).json({ ok: false, error: `No existe el item "${identifier}" en Archive.org. Revisa el identificador.` });
    }
    const meta = await metaRes.json();
    const files = (meta.files || []).filter((f) => f && f.name && !f.name.startsWith('__ia_') && !f.name.endsWith('_files.xml') && !f.name.endsWith('_meta.sqlite') && !f.name.endsWith('_meta.xml'));
    const mp4 = files.find((f) => /\.mp4$/i.test(f.name));
    if (!mp4) {
      return res.status(404).json({ ok: false, error: `El item "${identifier}" no tiene ningun archivo MP4.` });
    }
    const poster = files
      .filter((f) => /\.(jpg|jpeg|png|webp)$/i.test(f.name))
      .sort((a, b) => (b.size || 0) - (a.size || 0))[0] || null;
    const videoUrl = `https://archive.org/download/${identifier}/${encodeURIComponent(mp4.name)}`;
    const posterUrl = poster ? `https://archive.org/download/${identifier}/${encodeURIComponent(poster.name)}` : null;
    let vistas = 0;
    if (fbDb) {
      const snap = await fbDb.ref('videos/' + identifier + '/vistas').once('value');
      if (typeof snap.val() === 'number') vistas = snap.val();
      await fbDb.ref('videos/' + identifier).set({
        title,
        identifier,
        video_url: videoUrl,
        poster_url: posterUrl,
        createdAt: Date.now(),
        vistas,
      });
      // Si se vuelve a registrar, se quita el bloqueo de un borrado anterior.
      await fbDb.ref('eliminados/' + identifier).remove();
    } else {
      return res.status(503).json({ ok: false, error: 'Firebase no esta configurado en el backend.' });
    }
    res.json({ ok: true, identifier, title, video_url: videoUrl, poster_url: posterUrl, vistas });
  } catch (err) {
    console.error('Error en /admin/registrar:', err.message);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// GET /videos — lista de dramas desde Realtime Database (con vistas).
app.get('/videos', async (req, res) => {
  if (!fbDb) {
    return res.status(503).json({ ok: false, error: 'El listado necesita Firebase. Pon FIREBASE_SERVICE_ACCOUNT y FIREBASE_DATABASE_URL en Environment en Render y redeploya.' });
  }
  try {
    // Se lee el nodo completo y se ordena en JS: orderByChild('createdAt')
    // ESCONDIA los registros sin createdAt (por ejemplo, los creados por
    // el contador de vistas), asi que algunos dramas nunca aparecian.
    const snap = await fbDb.ref('videos').once('value');
    const videos = [];
    snap.forEach((child) => videos.push({ identifier: child.key, ...(child.val() || {}) }));
    videos.sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));
    // Lista de eliminados: la web la usa para filtrar tambien lo que
    // viene de Archive.org, para que un drama borrado no resucite.
    const eliminados = [];
    const elimSnap = await fbDb.ref('eliminados').once('value');
    elimSnap.forEach((child) => eliminados.push(child.key));
    res.json({ ok: true, videos, eliminados });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// POST /video/:identifier/vista — suma +1 vista (publico, sin login).
// Llamalo una sola vez por visita, cuando el video empieza a reproducirse.
app.post('/video/:identifier/vista', async (req, res) => {
  if (!fbDb) {
    return res.status(503).json({ ok: false, error: 'El contador necesita Firebase. Pon FIREBASE_SERVICE_ACCOUNT y FIREBASE_DATABASE_URL en Environment en Render y redeploya.' });
  }
  const identifier = slugify(req.params.identifier);
  try {
    // Un drama eliminado no vuelve a contar vistas ni a resucitar su ficha.
    const bloqueado = await fbDb.ref('eliminados/' + identifier).once('value');
    if (bloqueado.exists()) {
      return res.status(404).json({ ok: false, error: 'Este drama fue eliminado.' });
    }
    const ref = fbDb.ref('videos/' + identifier + '/vistas');
    const result = await ref.transaction((v) => (v || 0) + 1);
    res.json({ ok: true, identifier, vistas: result.snapshot.val() });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// GET /video/:identifier/vistas — cuantas vistas lleva un drama.
app.get('/video/:identifier/vistas', async (req, res) => {
  if (!fbDb) {
    return res.status(503).json({ ok: false, error: 'El contador necesita Firebase.' });
  }
  try {
    const snap = await fbDb.ref('videos/' + slugify(req.params.identifier) + '/vistas').once('value');
    res.json({ ok: true, identifier: slugify(req.params.identifier), vistas: snap.val() || 0 });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// DELETE /video/:identifier (SOLO ADMIN) — elimina un drama no deseado.
// Quita la ficha de Realtime Database (ya no aparece en la web) y borra
// el video y el poster de Archive.org con la API S3 (DELETE por archivo).
app.delete('/video/:identifier', requireAdmin, async (req, res) => {
  const identifier = slugify(req.params.identifier);
  try {
    let ficha = null;
    if (fbDb) {
      const snap = await fbDb.ref('videos/' + identifier).once('value');
      ficha = snap.val();
      await fbDb.ref('videos/' + identifier).remove();
      // BLOQUEO PERMANENTE: el drama queda apuntado como eliminado, asi que
      // ni la lista de Archive.org de la web ni un conteo de vistas pueden
      // volver a mostrarlo. Solo se quita si se vuelve a publicar.
      await fbDb.ref('eliminados/' + identifier).set({ deletedAt: Date.now(), title: (ficha && ficha.title) || identifier });
    }
    // Nombres de archivo: desde la ficha Y desde Archive.org directamente
    // (por si la ficha ya no existe). Se incluyen los derivados (.ia.mp4,
    // miniaturas) para que la web no pueda resucitar el video con ellos.
    const archivos = new Set();
    if (ficha) {
      [ficha.video_url, ficha.poster_url].forEach((u) => {
        if (!u) return;
        try {
          const nombre = decodeURIComponent(String(u).split('/').pop());
          if (nombre) archivos.add(nombre);
        } catch (_) {}
      });
    }
    try {
      const metaRes = await fetch(`https://archive.org/metadata/${identifier}`);
      if (metaRes.ok) {
        const meta = await metaRes.json();
        (meta.files || []).forEach((f) => {
          if (!f || !f.name) return;
          if (f.name.startsWith('__ia_') || f.name.endsWith('_files.xml') || f.name.endsWith('_meta.xml') || f.name.endsWith('_meta.sqlite') || f.name.endsWith('_archive.torrent')) return;
          archivos.add(f.name);
        });
      }
    } catch (_) {}
    const borrados = [];
    const noBorrados = [];
    if (archiveAuth()) {
      for (const nombre of archivos) {
        try {
          const r = await fetch(`${ARCHIVE_S3}/${identifier}/${encodeURIComponent(nombre)}`, {
            method: 'DELETE',
            headers: { Authorization: archiveAuth() },
          });
          if (r.ok || r.status === 404) borrados.push(nombre);
          else noBorrados.push(nombre + ' (HTTP ' + r.status + ')');
        } catch (e) {
          noBorrados.push(nombre + ' (' + e.message + ')');
        }
      }
    }
    res.json({ ok: true, identifier, eliminado_de_la_web: true, archivos_borrados: borrados, archivos_no_borrados: noBorrados });
  } catch (err) {
    console.error('Error en DELETE /video:', err.message);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// GET /metadata/:identifier — lista publica de un drama (sin claves).
app.get('/metadata/:identifier', async (req, res) => {
  try {
    const r = await fetch(`https://archive.org/metadata/${encodeURIComponent(req.params.identifier)}`);
    if (!r.ok) return res.status(r.status).json({ ok: false, error: 'No se encontro ese drama en Archive.org.' });
    const data = await r.json();
    const files = (data.files || []).map((f) => ({
      name: f.name,
      url: `https://archive.org/download/${data.metadata.identifier}/${f.name}`,
      size: f.size,
      format: f.format,
    }));
    res.json({ ok: true, identifier: data.metadata.identifier, title: data.metadata.title, files });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.listen(PORT, () => {
  console.log(`Backend de dramas v2.7 escuchando en el puerto ${PORT}`);
  console.log(`Claves de Archive.org configuradas: ${Boolean(archiveAuth())}`);
  console.log(`Firebase configurado: ${firebaseListo()}`);
});
