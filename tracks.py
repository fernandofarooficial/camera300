import io
import threading
import time
import cv2
import re
import requests
import openpyxl
import psycopg2.extras
from urllib.parse import quote as _urlquote
from openpyxl.styles import Font, PatternFill, Alignment
from flask import Blueprint, render_template, jsonify, request, Response, send_file, make_response
from requests_toolbelt import MultipartEncoder
from datetime import datetime, timedelta, date

from config import get_faciais_conn, release_faciais_conn, get_pg_conn, release_pg_conn, HEIMDALL_URL, HEIMDALL_IMAGE_BASE, HEIMDALL_START_DATE, HEIMDALL_END_DATE, HEIMDALL_CONNECT_TIMEOUT, HEIMDALL_READ_TIMEOUT, ZIONS_API_URL, ZIONS_TOKEN, hoje_local, agora_local, SCORE_MINIMO, HEIMDALL_CONFIDENCE, DUP_SUGESTAO_SCORE
from tracer import trace

# Limita chamadas simultâneas ao Heimdall para evitar sobrecarga do servidor
_heimdall_semaphore = threading.Semaphore(3)

HEATMAP_API_URL  = "http://201.71.234.84:5001/api/heatmap"
HEATMAP_API_BASE = "http://201.71.234.84:5001"
HEATMAP_AUTH     = ("admin", "Heat26@vision")

# Retry para queries de boot (câmeras, CNPJ_STORE_MAP): quando vários serviços do VPS sobem juntos
# (ex. reboot), a conexão inicial ao Postgres remoto pode falhar por disputa transitória de conexões;
# sem retry, o worker ficava com os mapas vazios até o próximo restart manual (achado em 2026-09-01).
_BOOT_QUERY_RETRY_DELAYS = [3, 12, 20]  # segundos entre tentativas (total: até 4 tentativas)


def _carregar_cameras():
    """Carrega câmeras válidas com aliases compatíveis com o código legado."""
    for _tentativa, _delay in enumerate([0] + _BOOT_QUERY_RETRY_DELAYS, start=1):
        if _delay:
            time.sleep(_delay)
        try:
            conn = get_faciais_conn()
            try:
                cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                cursor.execute("""
                    SELECT
                        c.camera_id                     AS id_camera,
                        c.camera_name                   AS camera,
                        c.rtsp_url                      AS rstp,
                        c.created_at                    AS camera_criada_em,
                        ct.camera_type_id               AS id_tipo_camera,
                        ct.camera_type_name             AS tipo_camera,
                        s.store_id                      AS id_local,
                        s.store_short_name              AS nome_loja,
                        s.cep,
                        s.address_number                AS numero,
                        s.address_complement            AS complemento,
                        co.company_id                   AS id_empresa,
                        co.company_name                 AS empresa,
                        cg.company_group_id             AS id_grupo,
                        cg.company_group_name           AS grupo,
                        cot.company_type_id             AS id_tipo_empresa,
                        cot.company_type_name           AS tipo_empresa,
                        rg.retailer_group_id            AS id_dono,
                        rg.retailer_group_name          AS dono
                    FROM cameras c
                    LEFT JOIN camera_types  ct  ON ct.camera_type_id  = c.camera_type_id
                    LEFT JOIN stores        s   ON s.store_id          = c.store_id
                    LEFT JOIN companies     co  ON co.company_id       = s.company_id
                    LEFT JOIN company_groups cg ON cg.company_group_id = co.company_group_id
                    LEFT JOIN company_types  cot ON cot.company_type_id = co.company_type_id
                    LEFT JOIN retailer_groups rg ON rg.retailer_group_id = s.retailer_group_id
                    ORDER BY c.camera_id
                """)
                rows = cursor.fetchall()
                cursor.close()
                conn.rollback()
            finally:
                release_faciais_conn(conn)
            ids = [str(r["id_camera"]) for r in rows if r.get("id_camera") is not None]
            return ids, rows
        except Exception as e:
            print(f"[tracks] Aviso: falha ao carregar câmeras do banco (tentativa {_tentativa}): {e}", flush=True)
    print("[tracks] Aviso: câmeras não carregadas após todas as tentativas — Heimdall e mapas de loja "
          "ficarão vazios até reiniciar o serviço.", flush=True)
    return [], []


# IDs das câmeras a consultar e lista completa carregados da view vw_cameras_completo
CAMERA_IDS, CAMERAS_COMPLETO = _carregar_cameras()

# Mapas derivados das câmeras carregadas:
#   CAMERA_STORE_MAP      : camera_id (int) → store_id (int)
#   STORE_NAME_MAP        : store_id  (int) → nome da loja (str)
#   CAMERA_STORE_NAME_MAP : camera_id (int) → nome da loja (str)
#   STORE_CAMERAS_MAP     : store_id  (int) → set[camera_id]
CAMERA_STORE_MAP: dict = {}
STORE_NAME_MAP: dict = {}
CAMERA_STORE_NAME_MAP: dict = {}
STORE_CAMERAS_MAP: dict = {}
for _row in CAMERAS_COMPLETO:
    _cid = _row.get("id_camera")
    _sid = _row.get("id_local")
    _nome = _row.get("nome_loja") or _row.get("empresa") or (str(_sid) if _sid is not None else None)
    if _cid is not None:
        CAMERA_STORE_MAP[int(_cid)] = _sid
        if _nome:
            CAMERA_STORE_NAME_MAP[int(_cid)] = _nome
        if _sid is not None:
            STORE_CAMERAS_MAP.setdefault(int(_sid), set()).add(int(_cid))
    if _sid is not None and int(_sid) not in STORE_NAME_MAP and _nome:
        STORE_NAME_MAP[int(_sid)] = _nome

# CNPJ_STORE_MAP : microvix_cnpj (str) → store_id (int)
# Carregado de faciais.stores.microvix_cnpj (ver migration_0037). Retry: ver _BOOT_QUERY_RETRY_DELAYS.
CNPJ_STORE_MAP: dict = {}
for _tentativa, _delay in enumerate([0] + _BOOT_QUERY_RETRY_DELAYS, start=1):
    if _delay:
        time.sleep(_delay)
    try:
        _fc = get_faciais_conn()
        try:
            _cur = _fc.cursor()
            _cur.execute("SELECT store_id, cnpj FROM stores WHERE cnpj IS NOT NULL")
            for _r in _cur.fetchall():
                CNPJ_STORE_MAP[str(_r[1])] = int(_r[0])
            _cur.close()
            _fc.rollback()
        finally:
            release_faciais_conn(_fc)
        break
    except Exception as _exc:
        print(f"[tracks] Aviso: falha ao carregar CNPJ_STORE_MAP (tentativa {_tentativa}): {_exc}", flush=True)
else:
    print("[tracks] Aviso: CNPJ_STORE_MAP não carregado após todas as tentativas — tela Caixa ficará sem lojas até reiniciar o serviço.", flush=True)

def _cnpj_key(cnpj: str) -> str:
    """Normaliza CNPJ para lookup no CNPJ_STORE_MAP.
    faciais.stores.cnpj é int8 (sem zeros à esquerda);
    microvix.cnpj_emp é varchar(14) (pode ter zeros à esquerda).
    """
    digits = cnpj.strip().replace(".", "").replace("/", "").replace("-", "")
    return str(int(digits)) if digits.isdigit() else digits


tracks_bp = Blueprint("tracks", __name__)


def get_last_track_ids(limit=5):
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(
            """SELECT track_id,
                      detection_record_id AS id,
                      created_at,
                      person_id           AS id_unico,
                      image_path
               FROM detection_records
               ORDER BY detection_record_id DESC LIMIT %s""",
            (limit,),
        )
        rows = cursor.fetchall()
        cursor.close()
        conn.rollback()
        return rows
    finally:
        release_faciais_conn(conn)


def query_heimdall(track_id, log=True):
    """log=False não registra no tracer (busca de sugestões de duplicatas: milhares de consultas)."""
    if log:
        trace(track_id, f"query_heimdall: POST {HEIMDALL_URL} (câmeras: {CAMERA_IDS})")
    try:
        fields = [
            ("track_id",   track_id),
            ("confidence", str(HEIMDALL_CONFIDENCE)),
            ("start_date", HEIMDALL_START_DATE),
            ("end_date",   HEIMDALL_END_DATE),
        ]
        for cam_id in CAMERA_IDS:
            fields.append(("camera_id", cam_id))

        m = MultipartEncoder(fields=fields)
        with _heimdall_semaphore:
            resp = requests.post(
                HEIMDALL_URL,
                data=m,
                headers={"Content-Type": m.content_type},
                timeout=(HEIMDALL_CONNECT_TIMEOUT, HEIMDALL_READ_TIMEOUT),
            )
        if resp.status_code == 404:
            # trace(track_id, "query_heimdall: track_id não encontrado no Heimdall (404) — sem matches")
            return {}, None
        if not resp.ok:
            # trace(track_id, f"query_heimdall: ERRO HTTP {resp.status_code}")
            return None, f"HTTP {resp.status_code} — {resp.text[:500]}"
        # trace(track_id, f"query_heimdall: resposta OK ({resp.status_code})")
        return resp.json(), None
    except requests.exceptions.Timeout as e:
        if log:
            trace(track_id, f"query_heimdall: TIMEOUT ({HEIMDALL_CONNECT_TIMEOUT}s connect / {HEIMDALL_READ_TIMEOUT}s read) → {e}")
        return None, f"Timeout: {e}"
    except requests.exceptions.RequestException as e:
        # trace(track_id, f"query_heimdall: ERRO de rede → {e}")
        return None, str(e)
    except ValueError as e:
        # trace(track_id, f"query_heimdall: JSON inválido → {e}")
        return None, f"JSON inválido: {e}"


def build_image_url(camera_id, filename):
    if not camera_id or not filename:
        return None
    return f"{HEIMDALL_IMAGE_BASE}/{camera_id}/{filename}"


@tracks_bp.route("/tracks")
def tracks_page():
    rows = get_last_track_ids(5)
    results = []
    for row in rows:
        track_id = row["track_id"]
        # trace(track_id,"Chamando query_heimdall a partir de tracks_page")
        data, error = query_heimdall(track_id)
        results.append({
            "track_id": track_id,
            "db_id": row.get("id"),
            "db_created_at": str(row.get("created_at", "")),
            "data": data,
            "error": error,
            "image_base": HEIMDALL_IMAGE_BASE,
        })
    return render_template("tracks.html", results=results)


def fmt_timestamp(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value))
        return dt.strftime("%d/%m/%Y %H:%M:%S")
    except (ValueError, TypeError):
        return value


def fmt_score(value):
    try:
        return f"{float(value) * 100:.1f}%"
    except (ValueError, TypeError):
        return value


def fmt_score_nd(value):
    try:
        return f"{float(value) * 100:.0f}%"
    except (ValueError, TypeError):
        return value


GENDER_MAP = {0: "F", 1: "M"}


def get_best_face(track_id, data=None):
    """Retorna (image_path, camera_id, face_det_score) da face com maior score do Heimdall."""
    if data is None:
        # trace(track_id, "get_best_face: iniciado e já chamando query_heimdall")
        data, error = query_heimdall(str(track_id))
        if error or not data:
            # trace(track_id, f"get_best_face: sem dados do Heimdall → {error}")
            return None, None, None
    else:
        trace(track_id, "get_best_face: iniciado com dados já disponíveis")
    caras = (data.get("track") or {}).get("faces", [])
    # trace(track_id, f"get_best_face: {len(caras)} face(s) encontrada(s) em track.faces")
    best = None
    best_score = -1
    for face in caras:
        if not face.get("image_path"):
            continue
        try:
            score = float(face.get("face_det_score") or 0)
        except (ValueError, TypeError):
            score = 0
        if score > best_score:
            best_score = score
            best = face
    if best:
        # face_recgn_score não existe em track.faces[] — está em matches[].
        # Usa o maior score entre todos os matches disponíveis.
        recgn_score = None
        for match in (data.get("matches") or []):
            try:
                s = float(match.get("face_recgn_score") or 0) or None
            except (ValueError, TypeError):
                s = None
            if s is not None and (recgn_score is None or s > recgn_score):
                recgn_score = s
        trace(track_id, f"get_best_face: melhor face → image_path={best['image_path']} camera_id={best.get('camera_id')} score={best_score:.4f} recgn={recgn_score}")
        return best["image_path"], best.get("camera_id"), best_score if best_score >= 0 else None, recgn_score
    trace(track_id, "get_best_face: nenhuma face com image_path encontrada")
    return None, None, None, None


def get_pessoas_by_ids(id_unicos):
    """Retorna dict {id_unico: {nome, apelido}} para os ids fornecidos."""
    ids = [i for i in id_unicos if i is not None]
    if not ids:
        return {}
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        placeholders = ",".join(["%s"] * len(ids))
        cursor.execute(
            f"""SELECT person_id AS id_unico, full_name AS nome, nickname AS apelido
                FROM people WHERE person_id IN ({placeholders})""",
            ids,
        )
        pessoas = {p["id_unico"]: p for p in cursor.fetchall()}
        cursor.close()
        conn.rollback()
        return pessoas
    finally:
        release_faciais_conn(conn)


@tracks_bp.route("/tracks/resumo")
def tracks_resumo():
    rows = get_last_track_ids(30)

    id_unicos = [row.get("id_unico") for row in rows]
    pessoas = get_pessoas_by_ids(id_unicos)

    results = []
    for row in rows:
        track_id = row["track_id"]
        data, error = query_heimdall(track_id)

        faces = []
        if data and isinstance(data, dict):
            matches = data.get("matches", [])
            for face in matches:
                score_raw = face.get("face_det_score")
                try:
                    if score_raw is None or float(score_raw) < SCORE_MINIMO:
                        continue
                except (ValueError, TypeError):
                    continue
                gender_raw = face.get("gender")
                recgn_raw = face.get("face_recgn_score")
                faces.append({
                    "id":               face.get("id"),
                    "track_id":         face.get("track_id", track_id),
                    "age":              face.get("age"),
                    "gender":           GENDER_MAP.get(gender_raw, gender_raw),
                    "face_det_score":   fmt_score(score_raw) if score_raw is not None else None,
                    "face_recgn_score": fmt_score(recgn_raw) if recgn_raw is not None else None,
                    "image_path":       face.get("image_path"),
                    "image_url":        HEIMDALL_IMAGE_BASE + face["image_path"] if face.get("image_path") else None,
                    "timestamp":        fmt_timestamp(face.get("timestamp")),
                })

        id_unico = row.get("id_unico")
        pessoa = pessoas.get(id_unico, {})
        results.append({
            "track_id":   track_id,
            "db_id":      row.get("id"),
            "id_unico":   id_unico,
            "nome":       pessoa.get("nome"),
            "apelido":    pessoa.get("apelido"),
            "image_path": row.get("image_path"),
            "error":      error,
            "faces":      faces,
        })
    return render_template("tracks_resumo.html", results=results)


# Expressão SQL que normaliza um texto pra busca: minúsculas e sem acentos (o banco não tem a
# extensão unaccent). Uso: _SQL_SEM_ACENTO.format("p.full_name") ou .format("%s").
_SQL_SEM_ACENTO = (
    "translate(lower({}), 'áàâãäéèêëíìîïóòôõöúùûüçñ', 'aaaaaeeeeiiiiooooouuuucn')"
)


def _filtro_ids_nomes(raw, col_id="p.person_id"):
    """Filtro de pessoas por IDs e/ou trechos de nome/apelido (Lista e Tabuleiro).

    `raw` = termos separados por vírgula/ponto e vírgula/quebra de linha: termo só com dígitos é
    ID; qualquer outro é trecho de `p.full_name`/`p.nickname` (sem diferenciar maiúsculas nem
    acentos). A pessoa casa se bater com QUALQUER termo. Retorna (condição SQL ou None, params);
    a query precisa ter `people` com alias `p`."""
    ids, partes, params = [], [], []
    for part in (raw or "").replace('\n', ',').replace(';', ',').split(','):
        part = part.strip()
        if part.isdigit():
            ids.append(int(part))
        elif part:
            partes.append(
                f"({_SQL_SEM_ACENTO.format('p.full_name')} LIKE {_SQL_SEM_ACENTO.format('%s')}"
                f" OR {_SQL_SEM_ACENTO.format('p.nickname')} LIKE {_SQL_SEM_ACENTO.format('%s')})"
            )
            padrao = "%" + part.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            params.extend([padrao, padrao])
    if ids:
        partes.insert(0, f"{col_id} = ANY(%s)")
        params.insert(0, ids)
    if not partes:
        return None, []
    return "(" + " OR ".join(partes) + ")", params


@tracks_bp.route("/tracks/lista")
@tracks_bp.route("/m/tracks/lista")
def tracks_lista():
    per_page = 5
    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1

    ids_raw = request.args.get('ids', '').strip()
    flag_filter  = request.args.get('flag',  '').strip().upper()
    store_filter = request.args.get('store', 0, type=int)
    data_raw = request.args.get('data', '').strip()
    try:
        data_filter = date.fromisoformat(data_raw) if data_raw else None
    except ValueError:
        data_filter = None
    data_raw = data_filter.isoformat() if data_filter else ''
    camera_ids_loja = list(STORE_CAMERAS_MAP.get(store_filter, [])) if store_filter else []

    offset = (page - 1) * per_page

    # Monta condições WHERE dinamicamente
    conditions = ["r.person_id IS NOT NULL"]
    count_params: list = []
    termos_cond, termos_params = _filtro_ids_nomes(ids_raw, col_id="r.person_id")
    if termos_cond:
        conditions.append(termos_cond)
        count_params.extend(termos_params)
    if flag_filter:
        conditions.append("p.person_type_id = %s")
        count_params.append(flag_filter)
    if camera_ids_loja:
        conditions.append("r.camera_id = ANY(%s)")
        count_params.append(camera_ids_loja)
    # Filtro de data restringe também as ocorrências exibidas (não só quais pessoas aparecem)
    data_cond, data_params = "", []
    if data_filter:
        data_cond = " AND r.created_at >= %s AND r.created_at < %s"
        data_params = [data_filter, data_filter + timedelta(days=1)]
        conditions.append(data_cond[5:])
        count_params.extend(data_params)
    where = " AND ".join(conditions)

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cursor.execute(
            f"""SELECT COUNT(DISTINCT r.person_id) AS total
                FROM detection_records r
                LEFT JOIN people p ON r.person_id = p.person_id
                WHERE {where}""",
            count_params,
        )
        total = cursor.fetchone()["total"]
        total_pages = max(1, (total + per_page - 1) // per_page)

        cursor.execute(
            f"""SELECT r.person_id AS id_unico
                FROM detection_records r
                LEFT JOIN people p ON r.person_id = p.person_id
                WHERE {where}
                GROUP BY r.person_id
                ORDER BY MAX(r.created_at) DESC
                LIMIT %s OFFSET %s""",
            count_params + [per_page, offset],
        )
        id_unicos = [row["id_unico"] for row in cursor.fetchall()]

        groups = []
        if id_unicos:
            placeholders = ",".join(["%s"] * len(id_unicos))
            cursor.execute(f"""
                SELECT
                    r.detection_record_id       AS id,
                    r.track_id,
                    r.person_id                 AS id_unico,
                    r.image_path,
                    r.created_at,
                    r.camera_id,
                    r.detection_score           AS face_det_score,
                    r.recognition_score,
                    r.is_intruder,
                    r.is_unwanted,
                    p.full_name                 AS nome,
                    p.nickname                  AS apelido,
                    p.person_type_id            AS flag,
                    p.gender_id                 AS genero,
                    p.reference_track_id        AS track_id_base,
                    p.document                  AS doc,
                    p.age                       AS idade,
                    p.notes                     AS notas,
                    p.phone                     AS telefone,
                    p.email                     AS email,
                    p.duplicate_of_person_id    AS duplicata_de,
                    (SELECT COUNT(*) FROM people d
                     WHERE d.duplicate_of_person_id = p.person_id) AS n_duplicatas
                FROM detection_records r
                LEFT JOIN people p ON r.person_id = p.person_id
                WHERE r.person_id IN ({placeholders}){data_cond}
                ORDER BY r.created_at DESC
            """, id_unicos + data_params)
            rows = cursor.fetchall()

            groups_dict = {}
            for row in rows:
                key = row["id_unico"]
                if key not in groups_dict:
                    groups_dict[key] = {
                        "id_unico":      key,
                        "nome":          row["nome"],
                        "apelido":       row["apelido"],
                        "flag":          row["flag"],
                        "genero":        row["genero"],
                        "doc":           row["doc"],
                        "idade":         row["idade"],
                        "notas":         row["notas"],
                        "telefone":      row["telefone"],
                        "email":         row["email"],
                        "track_id_base": row["track_id_base"],
                        "duplicata_de":  row["duplicata_de"],
                        "n_duplicatas":  row["n_duplicatas"],
                        "foto":          None,
                        "ocorrencias":   [],
                    }
                if len(groups_dict[key]["ocorrencias"]) < 15:
                    groups_dict[key]["ocorrencias"].append({
                        "id":             row["id"],
                        "track_id":       row["track_id"],
                        "image_url":      HEIMDALL_IMAGE_BASE + row["image_path"] if row["image_path"] else None,
                        "created_at":     fmt_timestamp(row["created_at"]),
                        "camera_id":      row["camera_id"],
                        "face_det_score":    fmt_score_nd(row["face_det_score"])    if row.get("face_det_score")    is not None else None,
                        "recognition_score": fmt_score_nd(row["recognition_score"]) if row.get("recognition_score") is not None else None,
                        "intruso":        row["is_intruder"],
                        "indesejada":     row["is_unwanted"],
                    })
            groups = [groups_dict[k] for k in id_unicos if k in groups_dict]

            # Foto base buscada à parte, sem o filtro de data: o registro do reference_track_id
            # pode ser de outro dia que não o filtrado (e mesmo assim a foto base deve aparecer)
            cursor.execute(f"""
                SELECT DISTINCT ON (p.person_id) p.person_id, r.image_path
                FROM people p
                JOIN detection_records r ON r.track_id = p.reference_track_id
                                        AND r.person_id = p.person_id
                                        AND r.image_path IS NOT NULL
                WHERE p.person_id IN ({placeholders})
                ORDER BY p.person_id, r.created_at DESC
            """, id_unicos)
            for row in cursor.fetchall():
                if row["person_id"] in groups_dict:
                    groups_dict[row["person_id"]]["foto"] = HEIMDALL_IMAGE_BASE + row["image_path"]

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    cameras_map = {c["id_camera"]: c.get("camera") or str(c["id_camera"]) for c in CAMERAS_COMPLETO if c.get("id_camera") is not None}
    stores_list = [{"store_id": sid, "nome": nome} for sid, nome in sorted(STORE_NAME_MAP.items())]
    tmpl = "m_lista.html" if "/m/" in request.path else "tracks_lista.html"
    return render_template(tmpl, groups=groups, page=page, total_pages=total_pages,
                           cameras_map=cameras_map, camera_store_map=CAMERA_STORE_NAME_MAP,
                           ids_raw=ids_raw, flag_filter=flag_filter, data_filter=data_raw,
                           store_filter=store_filter, stores_list=stores_list)


@tracks_bp.route("/tracks/clientes")
@tracks_bp.route("/m/tracks/clientes")
def tracks_clientes():
    """Clientes do dia atual, ordenados por chegada (mais recente primeiro).
    Chegada = primeira detecção facial do dia (person_type_id='C'). Recapturas no
    mesmo dia não alteram a chegada já registrada.
    """
    store_filter = request.args.get('store', 0, type=int)
    hoje = hoje_local()

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        where_store = "AND dr.store_id = %s" if store_filter else ""
        params = [hoje, hoje] + ([store_filter] if store_filter else [])
        cursor.execute(f"""
            SELECT DISTINCT ON (dr.person_id)
                dr.person_id, dr.created_at AS chegada, dr.store_id, dr.camera_id, dr.image_path
            FROM detection_records dr
            JOIN people p ON p.person_id = dr.person_id
            WHERE p.person_type_id = 'C'
              AND dr.created_at >= %s AND dr.created_at < %s + INTERVAL '1 day'
              {where_store}
            ORDER BY dr.person_id, dr.created_at ASC
        """, params)
        chegadas = {row["person_id"]: dict(row) for row in cursor.fetchall()}

        clientes = []
        bills = []
        if chegadas:
            ids = list(chegadas.keys())
            placeholders = ",".join(["%s"] * len(ids))

            cursor.execute(f"""
                SELECT person_id AS id_unico, full_name AS nome, nickname AS apelido,
                       document AS doc, age AS idade, gender_id AS genero,
                       person_type_id AS flag, notes AS notas, phone AS telefone, email AS email
                FROM people
                WHERE person_id IN ({placeholders})
            """, ids)
            pessoas = {row["id_unico"]: dict(row) for row in cursor.fetchall()}

            # Visitas em dias anteriores (qualquer loja) — define se o cliente é recorrente
            cursor.execute(f"""
                SELECT person_id,
                       ARRAY_AGG(DISTINCT date(created_at) ORDER BY date(created_at) DESC) AS datas,
                       COUNT(DISTINCT date(created_at)) AS qtd
                FROM detection_records
                WHERE person_id IN ({placeholders}) AND created_at < %s
                GROUP BY person_id
            """, ids + [hoje])
            visitas_map = {row["person_id"]: row for row in cursor.fetchall()}

            for pid, chegada in chegadas.items():
                pessoa = pessoas.get(pid, {})
                visitas = visitas_map.get(pid)
                clientes.append({
                    **pessoa,
                    "id_unico":     pid,
                    "chegada":      chegada["chegada"].strftime("%H:%M:%S"),
                    "chegada_dt":   chegada["chegada"],
                    "store_id":     chegada["store_id"],
                    "loja_nome":    STORE_NAME_MAP.get(chegada["store_id"], "—") if chegada["store_id"] else "—",
                    "foto":         HEIMDALL_IMAGE_BASE + chegada["image_path"] if chegada["image_path"] else None,
                    "recorrente":   bool(visitas),
                    "visitas_qtd":  visitas["qtd"] if visitas else 0,
                    "visitas_datas": visitas["datas"] if visitas else [],
                    "compras":      [],
                    "ticket_medio": None,
                })
            clientes.sort(key=lambda c: c["chegada_dt"], reverse=True)

            # Bills confirmados dos clientes recorrentes — busca de compras/itens é feita depois,
            # direto em microvix_movimento (ver bloco abaixo)
            ids_recorrentes = [c["id_unico"] for c in clientes if c["recorrente"]]
            bills = []
            if ids_recorrentes:
                ph2 = ",".join(["%s"] * len(ids_recorrentes))
                cursor.execute(f"""
                    SELECT pp.person_id, pp.bill, pp.serie, s.cnpj::varchar AS cnpj_emp
                    FROM person_purchases pp
                    JOIN stores s ON s.store_id = pp.store_id
                    WHERE pp.person_id IN ({ph2}) AND pp.is_cancelled = false
                """, ids_recorrentes)
                bills = [dict(row) for row in cursor.fetchall()]

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    # Últimas compras por dia + produtos/quantidades — tudo numa única consulta direto em
    # microvix_movimento (não via mv_microvix_vendas, que perde a granularidade de série).
    # documento NÃO é uma chave confiável nem com cnpj_emp: cada série do Microvix tem sua própria
    # numeração sequencial e elas se sobrepõem constantemente — é a série, não a data, a causa raiz
    # do reaproveitamento de número. A chave de correspondência aqui é (cnpj_emp, documento, serie)
    # — pp.serie (2026-09, ver "Adiciona série/data a person_purchases" no CLAUDE.md) restringe a
    # NF exata quando conhecida; bills antigas sem serie (residual não resolvido no backfill) caem
    # no comportamento antigo (todas as séries daquele documento). Também restringe a venda
    # classificada como PF via microvix_clientes_fornecedores.tipo_cliente (IS NULL OR ='F'),
    # replicando o mesmo critério de mv_microvix_vendas (2026-09 — tipo_cliente substituiu
    # store_serie_rules/série, tabela descontinuada). Valor e itens vêm do mesmo conjunto de
    # linhas — não tem como ficar inconsistente entre si como no bug original.
    if bills:
        pg_conn = None
        try:
            pg_conn = get_pg_conn()
            pg_cur = pg_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            values_clause = ",".join(["(%s::integer,%s::varchar,%s::integer,%s::varchar)"] * len(bills))
            params_b = []
            for b in bills:
                params_b += [b["person_id"], (b["cnpj_emp"] or "").zfill(14), b["bill"], b["serie"]]
            pg_cur.execute(f"""
                SELECT v.person_id, mm.documento, mm.data_documento::date AS dia,
                       COALESCE(mp.nome, 'Produto ' || mm.cod_produto) AS produto,
                       mm.quantidade, mm.valor_total
                FROM microvix_movimento mm
                JOIN (VALUES {values_clause}) AS v(person_id, cnpj_emp, documento, serie)
                  ON v.cnpj_emp = mm.cnpj_emp AND v.documento = mm.documento
                 AND (v.serie IS NULL OR v.serie = mm.serie)
                LEFT JOIN microvix_clientes_fornecedores cf
                  ON cf.portal = mm.portal AND cf.cod_cliente = mm.codigo_cliente
                LEFT JOIN microvix_produtos mp ON mp.portal = mm.portal AND mp.cod_produto = mm.cod_produto
                WHERE mm.cod_natureza_operacao = '10030'
                  AND mm.cancelado <> 'S' AND mm.excluido <> 'S' AND mm.soma_relatorio = 'S'
                  AND (mm.tipo_transacao <> 'J' OR mm.tipo_transacao IS NULL)
                  AND (cf.tipo_cliente IS NULL OR cf.tipo_cliente = 'F')
            """, params_b)
            linhas = pg_cur.fetchall()
            pg_cur.close()
        except Exception as e:
            print(f"[clientes] Erro ao buscar compras/itens: {e}")
            linhas = []
        finally:
            if pg_conn:
                release_pg_conn(pg_conn)

        # Agrega por (person_id, dia): valor total, qtd de notas distintas, produtos+quantidade
        por_pessoa_dia: dict = {}
        # Ticket médio do cliente = valor total gasto (todo o histórico confirmado, não só os
        # 5 dias exibidos) / quantidade de notas fiscais distintas (não por linha de item).
        totais_pessoa: dict = {}
        for row in linhas:
            key = (row["person_id"], row["dia"])
            grupo = por_pessoa_dia.setdefault(key, {"valor": 0.0, "documentos": set(), "produtos": {}})
            grupo["valor"] += float(row["valor_total"] or 0)
            grupo["documentos"].add(row["documento"])
            grupo["produtos"][row["produto"]] = grupo["produtos"].get(row["produto"], 0) + float(row["quantidade"] or 0)

            total = totais_pessoa.setdefault(row["person_id"], {"valor": 0.0, "documentos": set()})
            total["valor"] += float(row["valor_total"] or 0)
            total["documentos"].add(row["documento"])

        compras_por_pessoa: dict = {}
        for (person_id, dia), grupo in por_pessoa_dia.items():
            itens = sorted(
                ({"produto": nome, "quantidade": int(qtd) if qtd == int(qtd) else round(qtd, 2)}
                 for nome, qtd in grupo["produtos"].items()),
                key=lambda i: i["quantidade"], reverse=True,
            )
            compras_por_pessoa.setdefault(person_id, []).append({
                "data_documento": dia,
                "valor": round(grupo["valor"], 2),
                "notas": len(grupo["documentos"]),
                "itens": itens,
            })

        for c in clientes:
            lst = compras_por_pessoa.get(c["id_unico"], [])
            lst.sort(key=lambda x: x["data_documento"], reverse=True)
            c["compras"] = lst[:5]
            total = totais_pessoa.get(c["id_unico"])
            c["ticket_medio"] = round(total["valor"] / len(total["documentos"]), 2) if total and total["documentos"] else None

    stores_list = [{"store_id": sid, "nome": nome} for sid, nome in sorted(STORE_NAME_MAP.items())]
    return render_template("tracks_clientes.html", clientes=clientes,
                           store_filter=store_filter, stores_list=stores_list,
                           hoje=hoje.strftime("%d/%m/%Y"))


@tracks_bp.route("/tracks/permanencia")
def tracks_permanencia():
    per_page = 5
    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1
    offset = (page - 1) * per_page

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cursor.execute("SELECT COUNT(DISTINCT person_id) AS total FROM detection_records WHERE person_id IS NOT NULL")
        total = cursor.fetchone()["total"]
        total_pages = max(1, (total + per_page - 1) // per_page)

        cursor.execute("""
            SELECT person_id AS id_unico
            FROM detection_records
            WHERE person_id IS NOT NULL
            GROUP BY person_id
            ORDER BY MAX(created_at) DESC
            LIMIT %s OFFSET %s
        """, (per_page, offset))
        id_unicos = [row["id_unico"] for row in cursor.fetchall()]

        groups = []
        if id_unicos:
            placeholders = ",".join(["%s"] * len(id_unicos))
            cursor.execute(f"""
                SELECT
                    r.detection_record_id       AS id,
                    r.track_id,
                    r.person_id                 AS id_unico,
                    r.image_path,
                    r.created_at,
                    p.full_name                 AS nome,
                    p.nickname                  AS apelido,
                    p.person_type_id            AS flag,
                    p.gender_id                 AS genero,
                    p.document                  AS doc,
                    p.age                       AS idade,
                    p.notes                     AS notas,
                    p.phone                     AS telefone,
                    p.email                     AS email,
                    p.reference_track_id        AS track_id_base
                FROM detection_records r
                LEFT JOIN people p ON r.person_id = p.person_id
                WHERE r.person_id IN ({placeholders})
                ORDER BY r.created_at ASC
            """, id_unicos)
            rows = cursor.fetchall()

            groups_dict = {}
            for row in rows:
                key = row["id_unico"]
                dia = row["created_at"].date() if row["created_at"] else None

                if key not in groups_dict:
                    groups_dict[key] = {
                        "id_unico":      key,
                        "nome":          row["nome"],
                        "apelido":       row["apelido"],
                        "flag":          row["flag"],
                        "genero":        row["genero"],
                        "doc":           row["doc"],
                        "idade":         row["idade"],
                        "notas":         row["notas"],
                        "telefone":      row["telefone"],
                        "email":         row["email"],
                        "track_id_base": row["track_id_base"],
                        "foto":          None,
                        "dias":          {},
                    }

                g = groups_dict[key]
                if g["foto"] is None and row["image_path"] and row["track_id"] == g["track_id_base"]:
                    g["foto"] = HEIMDALL_IMAGE_BASE + row["image_path"]

                if dia not in g["dias"]:
                    g["dias"][dia] = []
                g["dias"][dia].append(row)

            for key, g in groups_dict.items():
                dias_list = []
                for dia in sorted(g["dias"].keys(), reverse=True):
                    regs = g["dias"][dia]
                    primeira = regs[0]
                    ultima = regs[-1]

                    if len(regs) == 1 or (ultima["created_at"] - primeira["created_at"]) < timedelta(minutes=2):
                        duracao = timedelta(minutes=30)
                        estimado = True
                    else:
                        duracao = ultima["created_at"] - primeira["created_at"]
                        estimado = False

                    total_secs = int(duracao.total_seconds())
                    horas = total_secs // 3600
                    mins = (total_secs % 3600) // 60
                    if horas > 0:
                        perm_str = f"{horas}h {mins:02d}min"
                    else:
                        perm_str = f"{mins}min"

                    dias_list.append({
                        "dia":       str(dia),
                        "hora_ini":  fmt_timestamp(primeira["created_at"]),
                        "hora_fim":  fmt_timestamp(ultima["created_at"]) if not estimado else None,
                        "permanencia": perm_str,
                        "estimado":  estimado,
                        "image_url": HEIMDALL_IMAGE_BASE + primeira["image_path"] if primeira["image_path"] else None,
                    })
                g["dias"] = dias_list

            groups = [groups_dict[k] for k in id_unicos if k in groups_dict]

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    return render_template("tracks_permanencia.html", groups=groups, page=page, total_pages=total_pages)


# Mapeamento de campos do frontend (nomes legados) para colunas do schema faciais
_CAMPO_MAP = {
    "nome":    "full_name",
    "apelido": "nickname",
    "doc":     "document",
    "idade":   "age",
    "genero":  "gender_id",
    "flag":    "person_type_id",
    "notas":   "notes",
    "telefone": "phone",
    "email":   "email",
}


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>", methods=["POST"])
def atualizar_pessoa(id_unico):
    data = request.get_json(silent=True)
    if not data:
        return jsonify({"error": "JSON inválido"}), 400
    updates = {_CAMPO_MAP[k]: (v if v != "" else None) for k, v in data.items() if k in _CAMPO_MAP}
    if not updates:
        return jsonify({"error": "Nenhum campo válido"}), 400
    set_clause = ", ".join(f"{col} = %s" for col in updates)
    values = list(updates.values()) + [id_unico]
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor()
        cursor.execute(f"UPDATE people SET {set_clause} WHERE person_id = %s", values)
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/base", methods=["POST"])
def atualizar_base_pessoa(id_unico):
    data = request.get_json(silent=True)
    if not data or "track_id_base" not in data:
        return jsonify({"error": "track_id_base obrigatório"}), 400
    track_id_base = data["track_id_base"]
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor()
        cursor.execute("UPDATE people SET reference_track_id = %s WHERE person_id = %s", (track_id_base, id_unico))
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>", methods=["DELETE"])
def excluir_pessoa(id_unico):
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        _excluir_pessoa_e_coletas(cursor, id_unico)
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>", methods=["GET"])
def buscar_pessoa(id_unico):
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(
            """
            SELECT p.person_id AS id_unico, p.full_name AS nome, p.nickname AS apelido,
                   p.person_type_id AS flag, p.phone AS telefone, p.email AS email,
                   p.duplicate_of_person_id AS duplicata_de,
                   (SELECT r.image_path FROM detection_records r
                    WHERE r.track_id = p.reference_track_id AND r.image_path IS NOT NULL
                    ORDER BY r.detection_score DESC LIMIT 1) AS image_path
            FROM people p
            WHERE p.person_id = %s
            """,
            (id_unico,),
        )
        pessoa = cursor.fetchone()
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)
    if pessoa is None:
        return jsonify({"error": f"Pessoa {id_unico} não encontrada"}), 404
    pessoa = dict(pessoa)
    pessoa["foto"] = HEIMDALL_IMAGE_BASE + pessoa["image_path"] if pessoa.get("image_path") else None
    del pessoa["image_path"]
    return jsonify(pessoa)


HISTORICO_POR_PAGINA = 34


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/historico", methods=["GET"])
def historico_pessoa(id_unico):
    """Todos os reconhecimentos (detection_records) da pessoa, mais recentes primeiro,
    paginados de HISTORICO_POR_PAGINA. Página fora do intervalo cai na última."""
    pagina = request.args.get("pagina", 1, type=int)
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute("SELECT full_name, nickname FROM people WHERE person_id = %s", (id_unico,))
        pessoa = cursor.fetchone()
        if pessoa is None:
            cursor.close()
            conn.rollback()
            return jsonify({"error": f"Pessoa {id_unico} não encontrada"}), 404
        cursor.execute("SELECT COUNT(*) AS total FROM detection_records WHERE person_id = %s", (id_unico,))
        total = cursor.fetchone()["total"]
        total_paginas = max(1, (total + HISTORICO_POR_PAGINA - 1) // HISTORICO_POR_PAGINA)
        pagina = min(max(1, pagina), total_paginas)
        cursor.execute(
            """
            SELECT detection_record_id AS id, track_id, image_path, created_at, camera_id,
                   detection_score, recognition_score, is_intruder, is_unwanted
            FROM detection_records
            WHERE person_id = %s
            ORDER BY created_at DESC, detection_record_id DESC
            LIMIT %s OFFSET %s
            """,
            (id_unico, HISTORICO_POR_PAGINA, (pagina - 1) * HISTORICO_POR_PAGINA),
        )
        rows = cursor.fetchall()
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    cameras_map = {c["id_camera"]: c.get("camera") or str(c["id_camera"])
                   for c in CAMERAS_COMPLETO if c.get("id_camera") is not None}
    registros = [{
        "id":                r["id"],
        "track_id":          r["track_id"],
        "image_url":         HEIMDALL_IMAGE_BASE + r["image_path"] if r["image_path"] else None,
        "created_at":        fmt_timestamp(r["created_at"]),
        "camera_id":         r["camera_id"],
        "camera":            cameras_map.get(r["camera_id"]) if r["camera_id"] is not None else None,
        "loja":              CAMERA_STORE_NAME_MAP.get(r["camera_id"]) if r["camera_id"] is not None else None,
        "face_det_score":    fmt_score_nd(r["detection_score"]) if r["detection_score"] is not None else None,
        "recognition_score": fmt_score_nd(r["recognition_score"]) if r["recognition_score"] is not None else None,
        "intruso":           r["is_intruder"],
        "indesejada":        r["is_unwanted"],
    } for r in rows]
    return jsonify({
        "id_unico": id_unico,
        "nome": pessoa["full_name"],
        "apelido": pessoa["nickname"],
        "total": total,
        "pagina": pagina,
        "total_paginas": total_paginas,
        "por_pagina": HISTORICO_POR_PAGINA,
        "registros": registros,
    })


def _principal_de(cursor, person_id):
    """Retorna o person_id principal do grupo de duplicatas (o próprio, se não for duplicata),
    ou None se a pessoa não existe. duplicate_of_person_id sempre aponta direto pro principal."""
    cursor.execute("SELECT COALESCE(duplicate_of_person_id, person_id) AS principal FROM people WHERE person_id = %s",
                   (person_id,))
    row = cursor.fetchone()
    return row["principal"] if row else None


# ---- Estatística permanente de anomalias/duplicatas (faciais.quality_events) ----
# Os eventos são criados ao marcar e fechados com o tratamento aplicado. Gatilhos no banco cobrem o
# que for excluído por fora (Limpeza, outros sistemas) como coleta_removida/pessoa_removida, então
# aqui o evento é sempre fechado ANTES da exclusão, pra ficar registrado o tratamento certo.
# Funções auxiliares recebem cursor RealDictCursor.

def _abrir_eventos_grupo(cursor, principal):
    """Garante um evento de duplicata aberto pra cada duplicata do grupo de principal."""
    cursor.execute("SELECT fn_quality_dup_open(person_id, %s) FROM people WHERE duplicate_of_person_id = %s",
                   (principal, principal))


def _fechar_eventos_coleta(cursor, reg_ids, tratamento, tipos=("intruso", "indesejada"), destino=None):
    """Fecha os eventos de anomalia pendentes das coletas reg_ids com o tratamento informado."""
    if not reg_ids:
        return
    cursor.execute(
        """
        UPDATE quality_events SET treatment = %s, treated_at = now(), target_person_id = %s
        WHERE detection_record_id = ANY(%s) AND event_type = ANY(%s) AND treatment = 'pendente'
        """,
        (tratamento, destino, list(reg_ids), list(tipos)),
    )


def _fechar_evento_duplicata(cursor, person_id, tratamento, destino=None, coletas=None):
    cursor.execute(
        """
        UPDATE quality_events
        SET treatment = %s, treated_at = now(), target_person_id = %s, affected_records = %s
        WHERE event_type = 'duplicata' AND person_id = %s AND treatment IN ('pendente', 'mantida')
        """,
        (tratamento, destino, coletas, person_id),
    )


def _trocar_principal(cursor, novo, antigo):
    """novo (duplicata de antigo) vira o principal do grupo; o evento de duplicata passa pro antigo."""
    cursor.execute(
        """
        UPDATE people
        SET duplicate_of_person_id = CASE WHEN person_id = %(novo)s THEN NULL ELSE %(novo)s END
        WHERE person_id = %(antigo)s OR duplicate_of_person_id = %(antigo)s
        """,
        {"novo": novo, "antigo": antigo},
    )
    cursor.execute("SELECT fn_quality_dup_swap(%s, %s)", (novo, antigo))


def _vinculos_da_pessoa(cursor, person_id):
    """O que se perderia ao apagar a pessoa: compras confirmadas, vínculos manuais de NF e duplicatas."""
    cursor.execute(
        """
        SELECT (SELECT COUNT(*) FROM person_purchases WHERE person_id = %(p)s) AS compras,
               (SELECT COUNT(*) FROM manual_purchase_links WHERE person_id = %(p)s) AS vinculos_manuais,
               (SELECT COUNT(*) FROM people WHERE duplicate_of_person_id = %(p)s) AS duplicatas
        """,
        {"p": person_id},
    )
    return cursor.fetchone()


def _excluir_pessoa_e_coletas(cursor, person_id):
    """Exclui a pessoa e todas as coletas dela, registrando o tratamento nos eventos. Se for principal
    de um grupo, promove antes a duplicata de menor ID (o grupo não se desfaz). Retorna nº de coletas."""
    cursor.execute("SELECT MIN(person_id) AS novo FROM people WHERE duplicate_of_person_id = %s", (person_id,))
    novo = cursor.fetchone()["novo"]
    if novo is not None:
        _trocar_principal(cursor, novo, person_id)
    cursor.execute("SELECT detection_record_id FROM detection_records WHERE person_id = %s", (person_id,))
    reg_ids = [r["detection_record_id"] for r in cursor.fetchall()]
    _fechar_eventos_coleta(cursor, reg_ids, "coleta_excluida")
    _fechar_evento_duplicata(cursor, person_id, "pessoa_excluida", coletas=len(reg_ids))
    cursor.execute("DELETE FROM detection_records WHERE person_id = %s", (person_id,))
    cursor.execute("DELETE FROM people WHERE person_id = %s", (person_id,))
    return len(reg_ids)


def _excluir_pessoa_se_vazia(cursor, person_id):
    """Depois de mover uma coleta: apaga a pessoa de origem se ficou sem coletas — exceto se tiver
    compras, vínculos manuais ou duplicatas, que se perderiam junto. Retorna True se apagou."""
    cursor.execute("SELECT COUNT(*) AS total FROM detection_records WHERE person_id = %s", (person_id,))
    if cursor.fetchone()["total"] > 0:
        return False
    if any(_vinculos_da_pessoa(cursor, person_id).values()):
        return False
    _fechar_evento_duplicata(cursor, person_id, "pessoa_excluida", coletas=0)
    cursor.execute("DELETE FROM people WHERE person_id = %s", (person_id,))
    return True


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/duplicatas", methods=["GET"])
def buscar_duplicatas(id_unico):
    """Grupo de duplicatas da pessoa: o principal e todos os cadastros vinculados a ele."""
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        principal = _principal_de(cursor, id_unico)
        if principal is None:
            cursor.close()
            return jsonify({"error": f"Pessoa {id_unico} não encontrada"}), 404
        cursor.execute(
            """
            SELECT p.person_id AS id_unico, p.full_name AS nome, p.nickname AS apelido,
                   p.person_type_id AS flag, p.duplicate_of_person_id AS duplicata_de,
                   (SELECT r.image_path FROM detection_records r
                    WHERE r.track_id = p.reference_track_id AND r.image_path IS NOT NULL
                    ORDER BY r.detection_score DESC LIMIT 1) AS image_path
            FROM people p
            WHERE p.person_id = %s OR p.duplicate_of_person_id = %s
            ORDER BY p.person_id
            """,
            (principal, principal),
        )
        pessoas = [dict(r) for r in cursor.fetchall()]
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)
    for p in pessoas:
        p["foto"] = HEIMDALL_IMAGE_BASE + p["image_path"] if p["image_path"] else None
        del p["image_path"]
    return jsonify({
        "principal":  next(p for p in pessoas if p["id_unico"] == principal),
        "duplicatas": [p for p in pessoas if p["id_unico"] != principal],
    })


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/duplicatas", methods=["POST"])
def vincular_duplicatas(id_unico):
    """Marca os cadastros em body.ids como duplicatas do grupo de id_unico. Se id_unico já é
    duplicata, vincula ao principal dele; se algum id pertence a outro grupo (como principal ou
    duplicata), o grupo inteiro é absorvido (mantém o vínculo sempre direto ao principal, sem cadeia)."""
    data = request.get_json(silent=True) or {}
    try:
        ids = sorted({int(i) for i in data.get("ids", [])})
    except (TypeError, ValueError):
        return jsonify({"error": "ids inválidos"}), 400
    if not ids:
        return jsonify({"error": "Informe ao menos um ID"}), 400

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        principal, erro, status = _vincular_ao_grupo(cursor, id_unico, ids)
        if erro:
            conn.rollback()
            cursor.close()
            return jsonify({"error": erro}), status
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True, "principal": principal})


def _vincular_ao_grupo(cursor, id_unico, ids):
    """Vincula ids ao grupo de duplicatas de id_unico (sem commit). Retorna (principal, erro, http_status);
    erro None = ok. Usado por vincular_duplicatas e pela confirmação de sugestões."""
    principal = _principal_de(cursor, id_unico)
    if principal is None:
        return None, f"Pessoa {id_unico} não encontrada", 404

    cursor.execute(
        "SELECT person_id, COALESCE(duplicate_of_person_id, person_id) AS principal FROM people WHERE person_id = ANY(%s)",
        (list(ids),),
    )
    principais_de = {r["person_id"]: r["principal"] for r in cursor.fetchall()}
    faltando = [i for i in ids if i not in principais_de]
    if faltando:
        return None, "Pessoa(s) não encontrada(s): " + ", ".join(map(str, faltando)), 404

    # Cada id traz o grupo inteiro dele (principal + duplicatas): vincular só o id, quando ele é
    # duplicata de outro grupo, deixaria o principal antigo para trás, separado do resto.
    absorvidos = sorted({p for p in principais_de.values() if p != principal})
    if not absorvidos:
        return None, "ID(s) informado(s) já estão neste grupo", 400
    cursor.execute(
        "UPDATE people SET duplicate_of_person_id = %s WHERE person_id = ANY(%s) OR duplicate_of_person_id = ANY(%s)",
        (principal, absorvidos, absorvidos),
    )
    _abrir_eventos_grupo(cursor, principal)
    return principal, None, 200


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/duplicatas", methods=["DELETE"])
def desvincular_duplicata(id_unico):
    """Desfaz o vínculo de duplicata de id_unico (volta a ser um cadastro independente)."""
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor()
        cursor.execute("UPDATE people SET duplicate_of_person_id = NULL WHERE person_id = %s", (id_unico,))
        # Desvincular sem ter tratado = foi engano na marcação: o evento some da estatística
        cursor.execute(
            "DELETE FROM quality_events WHERE event_type = 'duplicata' AND person_id = %s AND treatment = 'pendente'",
            (id_unico,),
        )
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/pessoa/<int:id_unico>/principal", methods=["POST"])
def tornar_principal(id_unico):
    """Torna id_unico o principal do seu grupo de duplicatas: o principal antigo e as demais
    duplicatas passam a apontar pra ele (mantém o vínculo plano, sem cadeia)."""
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        antigo = _principal_de(cursor, id_unico)
        if antigo is None:
            cursor.close()
            return jsonify({"error": f"Pessoa {id_unico} não encontrada"}), 404
        if antigo == id_unico:
            cursor.close()
            return jsonify({"success": True, "principal": id_unico})
        _trocar_principal(cursor, id_unico, antigo)
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True, "principal": id_unico, "principal_anterior": antigo})


_CAMPOS_CADASTRO = ("full_name", "nickname", "document", "crm_key", "birth_date", "age",
                    "gender_id", "notes", "phone", "email")


def _campo_vazio(campo, valor):
    """Campo de cadastro sem informação útil — inclui os nomes provisórios AnônimoXXX / AXXX."""
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        return True
    if campo == "full_name":
        return re.fullmatch(r"Anônimo\d+", valor.strip()) is not None
    if campo == "nickname":
        return re.fullmatch(r"A\d+", valor.strip()) is not None
    return False


def _juntar_pessoa(cursor, origem, destino):
    """Junta origem em destino: coletas, compras e vínculos manuais de NF passam pro destino, campos
    vazios do cadastro do destino recebem os da origem (sem sobrescrever) e a origem é apagada.
    Retorna o nº de coletas movidas."""
    cursor.execute(f"SELECT person_id, {', '.join(_CAMPOS_CADASTRO)} FROM people WHERE person_id = ANY(%s)",
                   ([origem, destino],))
    rows = {r["person_id"]: r for r in cursor.fetchall()}
    o, d = rows[origem], rows[destino]
    preencher = {c: o[c] for c in _CAMPOS_CADASTRO if _campo_vazio(c, d[c]) and not _campo_vazio(c, o[c])}
    if preencher:
        sets = ", ".join(f"{c} = %s" for c in preencher)
        cursor.execute(f"UPDATE people SET {sets} WHERE person_id = %s", list(preencher.values()) + [destino])
    cursor.execute("UPDATE detection_records SET person_id = %s WHERE person_id = %s", (destino, origem))
    coletas = cursor.rowcount
    cursor.execute("UPDATE person_purchases SET person_id = %s WHERE person_id = %s", (destino, origem))
    cursor.execute("UPDATE manual_purchase_links SET person_id = %s WHERE person_id = %s", (destino, origem))
    _fechar_evento_duplicata(cursor, origem, "juntada", destino=destino, coletas=coletas)
    cursor.execute("DELETE FROM people WHERE person_id = %s", (origem,))
    return coletas


@tracks_bp.route("/tracks/api/duplicatas/<int:principal>/tratar", methods=["POST"])
def tratar_duplicatas(principal):
    """Trata as duplicatas do grupo de principal, cada uma com sua ação. Body:
    {acoes: [{id, acao, destino?}]} — acao: manter (vínculo continua, evento fechado como mantida),
    juntar (coletas/compras vão pro destino, default o principal, e o cadastro é apagado) ou excluir
    (cadastro e coletas apagados; bloqueado se houver compras). Tudo ou nada, numa transação."""
    data = request.get_json(silent=True) or {}
    try:
        acoes = [{"id": int(a["id"]), "acao": a["acao"],
                  "destino": int(a["destino"]) if a.get("destino") not in (None, "") else None}
                 for a in data.get("acoes") or []]
    except (TypeError, ValueError, KeyError):
        return jsonify({"error": "acoes inválidas"}), 400
    if not acoes:
        return jsonify({"error": "Nenhuma ação informada"}), 400
    if any(a["acao"] not in ("manter", "juntar", "excluir") for a in acoes):
        return jsonify({"error": "acao deve ser manter, juntar ou excluir"}), 400
    ids = [a["id"] for a in acoes]
    if len(set(ids)) != len(ids):
        return jsonify({"error": "ID repetido nas ações"}), 400

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute("SELECT person_id FROM people WHERE duplicate_of_person_id = %s", (principal,))
        do_grupo = {r["person_id"] for r in cursor.fetchall()}
        fora = [i for i in ids if i not in do_grupo]
        if fora:
            cursor.close()
            return jsonify({"error": f"Não são duplicatas do grupo {principal}: " + ", ".join(map(str, fora))}), 400

        saindo = {a["id"] for a in acoes if a["acao"] != "manter"}
        erros = []
        for a in acoes:
            if a["acao"] == "juntar":
                a["destino"] = a["destino"] or principal
                if a["destino"] == a["id"]:
                    erros.append(f"ID {a['id']}: o destino não pode ser o próprio cadastro.")
                elif a["destino"] in saindo:
                    erros.append(f"ID {a['id']}: o destino {a['destino']} também está sendo juntado/excluído.")
                else:
                    cursor.execute("SELECT 1 FROM people WHERE person_id = %s", (a["destino"],))
                    if cursor.fetchone() is None:
                        erros.append(f"ID {a['id']}: destino {a['destino']} não encontrado.")
            elif a["acao"] == "excluir":
                v = _vinculos_da_pessoa(cursor, a["id"])
                if v["compras"] or v["vinculos_manuais"]:
                    erros.append(f"ID {a['id']}: tem {v['compras']} compra(s) e {v['vinculos_manuais']} "
                                 f"vínculo(s) manual(is) de NF — use Juntar para não perder.")
        if erros:
            cursor.close()
            return jsonify({"error": "\n".join(erros)}), 409

        resultado = []
        for a in acoes:
            if a["acao"] == "manter":
                _fechar_evento_duplicata(cursor, a["id"], "mantida")
                resultado.append(f"{a['id']} mantida")
            elif a["acao"] == "juntar":
                n = _juntar_pessoa(cursor, a["id"], a["destino"])
                resultado.append(f"{a['id']} juntada a {a['destino']} ({n} coleta(s))")
            else:
                n = _excluir_pessoa_e_coletas(cursor, a["id"])
                resultado.append(f"{a['id']} excluída ({n} coleta(s))")
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    trace("SISTEMA", f"duplicatas do grupo {principal}: " + "; ".join(resultado))
    return jsonify({"success": True, "resultado": resultado})


@tracks_bp.route("/tracks/api/registro/<int:reg_id>", methods=["DELETE"])
def excluir_registro(reg_id):
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        _fechar_eventos_coleta(cursor, [reg_id], "coleta_excluida")
        cursor.execute("DELETE FROM detection_records WHERE detection_record_id = %s", (reg_id,))
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/registros/excluir", methods=["POST"])
def excluir_registros():
    """Exclui várias coletas de uma vez (ex.: todas as indesejadas ou intrusas exibidas). Body: {ids: [...]}."""
    data = request.get_json(silent=True) or {}
    try:
        ids = sorted({int(i) for i in data.get("ids", [])})
    except (TypeError, ValueError):
        return jsonify({"error": "ids inválidos"}), 400
    if not ids:
        return jsonify({"error": "Informe ao menos um ID"}), 400
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        _fechar_eventos_coleta(cursor, ids, "coleta_excluida")
        cursor.execute("DELETE FROM detection_records WHERE detection_record_id = ANY(%s)", (ids,))
        excluidos = cursor.rowcount
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    origem = "histórico" if data.get("origem") == "historico" else "anomalias"
    trace("SISTEMA", f"{origem}: {excluidos} coleta(s) excluída(s) em massa")
    return jsonify({"success": True, "excluidos": excluidos})


_ANOMALIA_COLUNAS = {"intruso": "is_intruder", "indesejada": "is_unwanted"}


@tracks_bp.route("/tracks/api/registro/<int:reg_id>/anomalia", methods=["POST"])
def marcar_anomalia(reg_id):
    """Marca/desmarca anomalias de um registro. Body: {intruso?: bool, indesejada?: bool} —
    só os campos enviados são alterados (independentes entre si)."""
    data = request.get_json(silent=True) or {}
    campos = {col: data[k] for k, col in _ANOMALIA_COLUNAS.items() if k in data}
    if not campos or not all(isinstance(v, bool) for v in campos.values()):
        return jsonify({"error": "Informe intruso e/ou indesejada (true/false)"}), 400
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        sets = ", ".join(f"{col} = %s" for col in campos)
        cursor.execute(
            f"""UPDATE detection_records SET {sets} WHERE detection_record_id = %s
                RETURNING is_intruder AS intruso, is_unwanted AS indesejada""",
            list(campos.values()) + [reg_id],
        )
        row = cursor.fetchone()
        if row is not None:
            for tipo, col in _ANOMALIA_COLUNAS.items():
                if col not in campos:
                    continue
                if campos[col]:
                    cursor.execute(
                        """
                        INSERT INTO quality_events
                            (event_type, detection_record_id, person_id, person_type_id, camera_id, store_id,
                             occurred_on, occurred_at, image_path)
                        SELECT %s, r.detection_record_id, r.person_id, p.person_type_id, r.camera_id,
                               COALESCE(r.store_id, c.store_id), COALESCE(r.created_at::date, CURRENT_DATE),
                               r.created_at, r.image_path
                        FROM detection_records r
                        LEFT JOIN people p ON p.person_id = r.person_id
                        LEFT JOIN cameras c ON c.camera_id = r.camera_id
                        WHERE r.detection_record_id = %s
                        ON CONFLICT DO NOTHING
                        """,
                        (tipo, reg_id),
                    )
                else:
                    # Desmarcar sem ter tratado = foi engano na marcação: o evento some da estatística
                    cursor.execute(
                        "DELETE FROM quality_events WHERE event_type = %s AND detection_record_id = %s AND treatment = 'pendente'",
                        (tipo, reg_id),
                    )
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    if row is None:
        return jsonify({"error": "Registro não encontrado"}), 404
    return jsonify({"success": True, **row})


@tracks_bp.route("/tracks/api/registro/<int:reg_id>/mover", methods=["POST"])
def mover_registro(reg_id):
    data = request.get_json(silent=True)
    if not data or "id_unico" not in data:
        return jsonify({"error": "id_unico obrigatório"}), 400
    id_unico = data["id_unico"]
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute("SELECT person_id FROM people WHERE person_id = %s", (id_unico,))
        if cursor.fetchone() is None:
            cursor.close()
            release_faciais_conn(conn)
            return jsonify({"error": f"Pessoa {id_unico} não encontrada"}), 404

        pessoa_excluida = bool(_mover_coletas(cursor, [reg_id], id_unico))
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True, "pessoa_excluida": pessoa_excluida})


def _mover_coletas(cursor, reg_ids, destino):
    """Move as coletas reg_ids para a pessoa destino (limpa Intruso e fecha o evento como
    `vinculada`). Pessoas de origem que ficarem vazias são removidas (_excluir_pessoa_se_vazia).
    Retorna a lista de pessoas de origem removidas."""
    cursor.execute("SELECT DISTINCT person_id FROM detection_records WHERE detection_record_id = ANY(%s)",
                   (list(reg_ids),))
    origens = sorted(r["person_id"] for r in cursor.fetchall() if r["person_id"] and r["person_id"] != destino)
    _fechar_eventos_coleta(cursor, reg_ids, "vinculada", tipos=("intruso",), destino=destino)
    cursor.execute("UPDATE detection_records SET person_id = %s, is_intruder = FALSE WHERE detection_record_id = ANY(%s)",
                   (destino, list(reg_ids)))
    return [pid for pid in origens if _excluir_pessoa_se_vazia(cursor, pid)]


@tracks_bp.route("/tracks/api/registros/mover", methods=["POST"])
def mover_registros():
    """Move várias coletas para uma pessoa existente (Histórico da Lista). Body: {ids, id_unico}."""
    data = request.get_json(silent=True) or {}
    try:
        ids = sorted({int(i) for i in data.get("ids", [])})
        destino = int(data.get("id_unico"))
    except (TypeError, ValueError):
        return jsonify({"error": "ids/id_unico inválidos"}), 400
    if not ids:
        return jsonify({"error": "Informe ao menos um ID"}), 400
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute("SELECT 1 FROM people WHERE person_id = %s", (destino,))
        if cursor.fetchone() is None:
            cursor.close()
            return jsonify({"error": f"Pessoa {destino} não encontrada"}), 404
        cursor.execute("SELECT COUNT(*) AS n FROM detection_records WHERE detection_record_id = ANY(%s)", (ids,))
        achados = cursor.fetchone()["n"]
        if achados != len(ids):
            cursor.close()
            return jsonify({"error": f"{len(ids) - achados} coleta(s) não encontrada(s) — recarregue o histórico"}), 404
        excluidas = _mover_coletas(cursor, ids, destino)
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    trace("SISTEMA", f"histórico: {len(ids)} coleta(s) movida(s) para a pessoa {destino}")
    return jsonify({"success": True, "movidos": len(ids), "pessoas_excluidas": excluidas})


@tracks_bp.route("/tracks/api/registro/<int:reg_id>/nova-pessoa", methods=["POST"])
def nova_pessoa_de_registro(reg_id):
    """Cria nova pessoa a partir de um registro, com os mesmos defaults do fluxo de API."""
    from config import FLAG_NOVO_ANONIMO
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cursor.execute(
            "SELECT track_id, person_id FROM detection_records WHERE detection_record_id = %s",
            (reg_id,),
        )
        row = cursor.fetchone()
        if row is None:
            cursor.close()
            return jsonify({"error": "Registro não encontrado"}), 404

        track_id = row["track_id"]
        person_id_original = row["person_id"]

        cursor.execute(
            "INSERT INTO people (reference_track_id, person_type_id) VALUES (%s, %s) RETURNING person_id",
            (track_id, FLAG_NOVO_ANONIMO),
        )
        new_id = cursor.fetchone()["person_id"]
        conn.commit()

        full_name = f"Anônimo{new_id:03}"
        nickname  = f"A{new_id:03}"
        cursor.execute(
            "UPDATE people SET full_name = %s, nickname = %s WHERE person_id = %s",
            (full_name, nickname, new_id),
        )
        _fechar_eventos_coleta(cursor, [reg_id], "nova_pessoa", tipos=("intruso",), destino=new_id)
        cursor.execute(
            "UPDATE detection_records SET person_id = %s, is_intruder = FALSE WHERE detection_record_id = %s",
            (new_id, reg_id),
        )

        pessoa_excluida = False
        if person_id_original and person_id_original != new_id:
            pessoa_excluida = _excluir_pessoa_se_vazia(cursor, person_id_original)

        conn.commit()
        cursor.close()
        return jsonify({"success": True, "person_id": new_id, "nome": full_name, "pessoa_excluida": pessoa_excluida})
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)


@tracks_bp.route("/tracks/api/registros/nova-pessoa", methods=["POST"])
def nova_pessoa_de_registros():
    """Cria UMA nova pessoa com várias coletas (Histórico da Lista). Body: {ids: [...]}.

    Mesmos defaults de nova_pessoa_de_registro; a foto base (reference_track_id) é o track da
    coleta marcada com foto e maior detection_score. Pessoas de origem que ficarem vazias são
    removidas (salvo compras/vínculos/duplicatas, ver _excluir_pessoa_se_vazia)."""
    from config import FLAG_NOVO_ANONIMO
    data = request.get_json(silent=True) or {}
    try:
        ids = sorted({int(i) for i in data.get("ids", [])})
    except (TypeError, ValueError):
        return jsonify({"error": "ids inválidos"}), 400
    if not ids:
        return jsonify({"error": "Informe ao menos um ID"}), 400
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(
            """
            SELECT detection_record_id, track_id, person_id, image_path
            FROM detection_records WHERE detection_record_id = ANY(%s)
            ORDER BY (image_path IS NOT NULL) DESC, detection_score DESC NULLS LAST, detection_record_id
            """,
            (ids,),
        )
        rows = cursor.fetchall()
        if len(rows) != len(ids):
            cursor.close()
            return jsonify({"error": f"{len(ids) - len(rows)} coleta(s) não encontrada(s) — recarregue o histórico"}), 404

        cursor.execute(
            "INSERT INTO people (reference_track_id, person_type_id) VALUES (%s, %s) RETURNING person_id",
            (rows[0]["track_id"], FLAG_NOVO_ANONIMO),
        )
        new_id = cursor.fetchone()["person_id"]
        full_name = f"Anônimo{new_id:03}"
        cursor.execute(
            "UPDATE people SET full_name = %s, nickname = %s WHERE person_id = %s",
            (full_name, f"A{new_id:03}", new_id),
        )
        _fechar_eventos_coleta(cursor, ids, "nova_pessoa", tipos=("intruso",), destino=new_id)
        cursor.execute(
            "UPDATE detection_records SET person_id = %s, is_intruder = FALSE WHERE detection_record_id = ANY(%s)",
            (new_id, ids),
        )

        excluidas = []
        for pid in sorted({r["person_id"] for r in rows if r["person_id"]}):
            if _excluir_pessoa_se_vazia(cursor, pid):
                excluidas.append(pid)

        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    trace("SISTEMA", f"histórico: nova pessoa {new_id} criada com {len(ids)} coleta(s)")
    return jsonify({"success": True, "person_id": new_id, "nome": full_name,
                    "movidos": len(ids), "pessoas_excluidas": excluidas})


@tracks_bp.route("/tracks/tabuleiro")
@tracks_bp.route("/m/tracks/tabuleiro")
def tracks_tabuleiro():
    per_page = 30
    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1
    offset = (page - 1) * per_page

    q_raw = request.args.get('q', '').strip()
    filtro_cond, filtro_params = _filtro_ids_nomes(q_raw)
    where = filtro_cond or "TRUE"

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cursor.execute(f"SELECT COUNT(*) AS total FROM people p WHERE {where}", filtro_params)
        total = cursor.fetchone()["total"]
        total_pages = max(1, (total + per_page - 1) // per_page)

        cursor.execute(f"""
            SELECT
                p.person_id                 AS id_unico,
                p.full_name                 AS nome,
                p.nickname                  AS apelido,
                p.person_type_id            AS flag,
                p.gender_id                 AS genero,
                p.document                  AS doc,
                p.age                       AS idade,
                p.notes                     AS notas,
                p.phone                     AS telefone,
                p.email                     AS email,
                p.duplicate_of_person_id    AS duplicata_de,
                (SELECT COUNT(*) FROM people d
                 WHERE d.duplicate_of_person_id = p.person_id) AS n_duplicatas,
                (SELECT r.image_path FROM detection_records r
                 WHERE r.track_id = p.reference_track_id AND r.image_path IS NOT NULL
                 ORDER BY r.detection_score DESC LIMIT 1) AS image_path
            FROM people p
            WHERE {where}
            ORDER BY p.person_id DESC
            LIMIT %s OFFSET %s
        """, filtro_params + [per_page, offset])
        pessoas = cursor.fetchall()

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    pessoas = [dict(p) for p in pessoas]
    for p in pessoas:
        p["foto"] = HEIMDALL_IMAGE_BASE + p["image_path"] if p["image_path"] else None

    tmpl = "m_tabuleiro.html" if "/m/" in request.path else "tracks_tabuleiro.html"
    return render_template(tmpl, pessoas=pessoas, page=page, total_pages=total_pages, q=q_raw)


@tracks_bp.route("/tracks/quadro")
@tracks_bp.route("/m/tracks/quadro")
def tracks_quadro():
    from datetime import date, timedelta
    today = hoje_local()
    week_ago = today - timedelta(days=7)

    d_ini = request.args.get('d_ini', week_ago.isoformat())
    d_fim = request.args.get('d_fim', today.isoformat())
    h_ini = request.args.get('h_ini', week_ago.isoformat())
    h_fim = request.args.get('h_fim', today.isoformat())
    p_ini = request.args.get('p_ini', week_ago.isoformat())
    p_fim = request.args.get('p_fim', today.isoformat())
    e_ini = request.args.get('e_ini', week_ago.isoformat())
    e_fim = request.args.get('e_fim', today.isoformat())
    perm_ini = request.args.get('perm_ini', week_ago.isoformat())
    perm_fim = request.args.get('perm_fim', today.isoformat())
    gd_ini = request.args.get('gd_ini', week_ago.isoformat())
    gd_fim = request.args.get('gd_fim', today.isoformat())
    fat_ini = request.args.get('fat_ini', week_ago.isoformat())
    fat_fim = request.args.get('fat_fim', today.isoformat())
    top_ini = request.args.get('top_ini', week_ago.isoformat())
    top_fim = request.args.get('top_fim', today.isoformat())

    # ── Faturamento diário (PostgreSQL microvix) ──────────────────────────────
    faturamento_por_dia = []
    pg_conn = None
    try:
        pg_conn = get_pg_conn()
        pg_cur = pg_conn.cursor()
        pg_cur.execute("""
            SELECT
                data_lancamento::date AS data_doc,
                COUNT(DISTINCT documento) AS qtd_notas,
                SUM(valor_liquido) AS soma
            FROM microvix_movimento
            WHERE cod_natureza_operacao = '10030'
              AND cancelado = 'N'
              AND excluido = 'N'
              AND (tipo_transacao <> 'J' OR tipo_transacao IS NULL)
              AND data_lancamento::date BETWEEN %s AND %s
            GROUP BY data_lancamento::date
            ORDER BY data_lancamento::date ASC
        """, (fat_ini, fat_fim))
        for row in pg_cur.fetchall():
            faturamento_por_dia.append({
                "dia": str(row[0]),
                "qtd_notas": int(row[1]),
                "soma": float(row[2]) if row[2] is not None else 0.0,
                "qtd_clientes": 0,
            })
        pg_cur.close()
    except Exception as e:
        print(f"[quadro] Erro PostgreSQL faturamento: {e}")
    finally:
        if pg_conn:
            release_pg_conn(pg_conn)

    # ── Top 10 produtos por faturamento (PostgreSQL microvix) ─────────────────
    top10_produtos = []
    pg_conn2 = None
    try:
        pg_conn2 = get_pg_conn()
        pg_cur2 = pg_conn2.cursor()
        pg_cur2.execute("""
            SELECT
                m.cod_produto,
                p.nome AS nome_produto,
                COUNT(DISTINCT m.documento) AS qtd_notas,
                ROUND(SUM(m.valor_liquido)::numeric, 2) AS soma_valor
            FROM microvix_movimento m
            LEFT JOIN microvix_produtos p
                   ON m.cod_produto = p.cod_produto
            WHERE m.cod_natureza_operacao = '10030'
              AND m.cancelado = 'N'
              AND m.excluido = 'N'
              AND (m.tipo_transacao <> 'J' OR m.tipo_transacao IS NULL)
              AND m.data_lancamento::date BETWEEN %s AND %s
            GROUP BY m.cod_produto, p.nome
            ORDER BY soma_valor DESC
            LIMIT 10
        """, (top_ini, top_fim))
        for row in pg_cur2.fetchall():
            top10_produtos.append({
                "nome": row[1] or f"Cód. {row[0]}",
                "qtd_notas": int(row[2]),
                "soma_valor": float(row[3]) if row[3] is not None else 0.0,
            })
        pg_cur2.close()
    except Exception as e:
        print(f"[quadro] Erro PostgreSQL top10 produtos: {e}")
    finally:
        if pg_conn2:
            release_pg_conn(pg_conn2)

    # ── Clientes por dia no intervalo do faturamento (PostgreSQL faciais) ─────
    if faturamento_por_dia:
        try:
            _conn_fat = get_faciais_conn()
            try:
                _cur_fat = _conn_fat.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                _cur_fat.execute("""
                    SELECT DATE(r.created_at) AS dia, COUNT(DISTINCT r.person_id) AS total
                    FROM detection_records r
                    JOIN people p ON r.person_id = p.person_id
                    WHERE DATE(r.created_at) BETWEEN %s AND %s
                      AND p.person_type_id IN ('C', 'A')
                    GROUP BY DATE(r.created_at)
                """, (fat_ini, fat_fim))
                clientes_map = {str(row["dia"]): row["total"] for row in _cur_fat.fetchall()}
                _cur_fat.close()
                _conn_fat.rollback()
                for entry in faturamento_por_dia:
                    entry["qtd_clientes"] = clientes_map.get(entry["dia"], 0)
            finally:
                release_faciais_conn(_conn_fat)
        except Exception as e:
            print(f"[quadro] Erro faciais clientes/faturamento: {e}")

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cursor.execute("""
            SELECT
                DATE(r.created_at) AS dia,
                COUNT(DISTINCT CASE WHEN mg.primeira = DATE(r.created_at) THEN r.person_id END) AS novos,
                COUNT(DISTINCT CASE WHEN mg.primeira < DATE(r.created_at) THEN r.person_id END) AS retornantes
            FROM detection_records r
            JOIN people p ON r.person_id = p.person_id
            JOIN (
                SELECT person_id, MIN(DATE(created_at)) AS primeira
                FROM detection_records
                GROUP BY person_id
            ) mg ON r.person_id = mg.person_id
            WHERE DATE(r.created_at) BETWEEN %s AND %s
              AND p.person_type_id IN ('C', 'A')
            GROUP BY DATE(r.created_at)
            ORDER BY dia ASC
        """, (d_ini, d_fim))
        rows = cursor.fetchall()
        ocorrencias_por_dia = [
            {"dia": str(r["dia"]), "novos": r["novos"], "retornantes": r["retornantes"]}
            for r in rows
        ]

        cursor.execute("""
            SELECT EXTRACT(HOUR FROM primeira.created_at)::int AS hora, COUNT(*) AS total
            FROM (
                SELECT r.person_id, DATE(r.created_at) AS dia, MIN(r.created_at) AS created_at
                FROM detection_records r
                JOIN people p ON r.person_id = p.person_id
                WHERE DATE(r.created_at) BETWEEN %s AND %s
                  AND p.person_type_id IN ('C', 'A')
                GROUP BY r.person_id, DATE(r.created_at)
            ) AS primeira
            GROUP BY EXTRACT(HOUR FROM primeira.created_at)::int
            ORDER BY hora ASC
        """, (h_ini, h_fim))
        rows_hora = cursor.fetchall()

        cursor.execute("""
            SELECT p.nickname AS apelido, COUNT(DISTINCT DATE(r.created_at)) AS total
            FROM detection_records r
            JOIN people p ON r.person_id = p.person_id
            WHERE DATE(r.created_at) BETWEEN %s AND %s
              AND p.person_type_id IN ('C', 'A')
            GROUP BY r.person_id, p.nickname
            HAVING COUNT(DISTINCT DATE(r.created_at)) >= 3
            ORDER BY total DESC
        """, (p_ini, p_fim))
        rows_pessoa = cursor.fetchall()

        cursor.execute("""
            SELECT
              CASE
                WHEN p.age BETWEEN 0  AND 25 THEN '00-25'
                WHEN p.age BETWEEN 26 AND 35 THEN '26-35'
                WHEN p.age BETWEEN 36 AND 45 THEN '36-45'
                WHEN p.age BETWEEN 46 AND 55 THEN '46-55'
                WHEN p.age BETWEEN 56 AND 65 THEN '56-65'
                WHEN p.age > 65              THEN '65+'
              END AS faixa,
              COUNT(*) AS total
            FROM (
                SELECT DISTINCT r.person_id, DATE(r.created_at) AS dia
                FROM detection_records r
                JOIN people p ON r.person_id = p.person_id
                WHERE DATE(r.created_at) BETWEEN %s AND %s
                  AND p.person_type_id = 'C'
                  AND p.age IS NOT NULL
            ) AS uniq
            JOIN people p ON uniq.person_id = p.person_id
            GROUP BY faixa
        """, (e_ini, e_fim))
        rows_etaria = cursor.fetchall()

        cursor.execute("""
            SELECT r.person_id AS id_unico, p.gender_id AS genero,
                   MIN(r.created_at) AS primeira, MAX(r.created_at) AS ultima
            FROM detection_records r
            JOIN people p ON r.person_id = p.person_id
            WHERE DATE(r.created_at) BETWEEN %s AND %s
              AND p.person_type_id IN ('C', 'A')
            GROUP BY r.person_id, DATE(r.created_at), p.gender_id
        """, (perm_ini, perm_fim))
        rows_perm = cursor.fetchall()

        cursor.execute("""
            SELECT DATE(r.created_at) AS dia, p.gender_id AS genero, COUNT(DISTINCT r.person_id) AS total
            FROM detection_records r
            JOIN people p ON r.person_id = p.person_id
            WHERE DATE(r.created_at) BETWEEN %s AND %s
              AND p.person_type_id IN ('C', 'A')
              AND p.gender_id IN ('M', 'F')
            GROUP BY DATE(r.created_at), p.gender_id
            ORDER BY dia ASC
        """, (gd_ini, gd_fim))
        rows_genero_dia = cursor.fetchall()

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    def _perm_minutos(primeira, ultima):
        diff = ultima - primeira
        if diff < timedelta(minutes=2):
            return 30.0
        return diff.total_seconds() / 60

    def _fmt_media(vals):
        if not vals:
            return "—"
        avg = sum(vals) / len(vals)
        h = int(avg) // 60
        m = int(avg) % 60
        return f"{h}h {m:02d}min" if h > 0 else f"{m}min"

    perms_total, perms_M, perms_F = [], [], []
    for row in rows_perm:
        mins = _perm_minutos(row["primeira"], row["ultima"])
        perms_total.append(mins)
        if row["genero"] == "M":
            perms_M.append(mins)
        elif row["genero"] == "F":
            perms_F.append(mins)

    def _avg(vals):
        return round(sum(vals) / len(vals), 1) if vals else 0

    permanencia_media = [
        {"label": "Total",     "minutos": _avg(perms_total), "fmt": _fmt_media(perms_total)},
        {"label": "Masculino", "minutos": _avg(perms_M),     "fmt": _fmt_media(perms_M)},
        {"label": "Feminino",  "minutos": _avg(perms_F),     "fmt": _fmt_media(perms_F)},
    ]

    gd_map = {}
    for row in rows_genero_dia:
        dia = str(row["dia"])
        if dia not in gd_map:
            gd_map[dia] = {"M": 0, "F": 0}
        gd_map[dia][row["genero"]] = row["total"]
    genero_por_dia = [
        {"dia": d, "M": gd_map[d]["M"], "F": gd_map[d]["F"]}
        for d in sorted(gd_map)
    ]

    horas_map = {r["hora"]: r["total"] for r in rows_hora}
    ocorrencias_por_hora = [
        {"faixa": "00h00-07h59", "total": sum(horas_map.get(h, 0) for h in range(0, 8))},
        *[{"faixa": f"{h:02d}h00-{h:02d}h59", "total": horas_map.get(h, 0)} for h in range(8, 19)],
        {"faixa": "19h00-21h59", "total": sum(horas_map.get(h, 0) for h in range(19, 22))},
        {"faixa": "22h00-23h59", "total": sum(horas_map.get(h, 0) for h in range(22, 24))},
    ]
    ocorrencias_por_pessoa = [
        {"apelido": r["apelido"], "total": r["total"]}
        for r in rows_pessoa
    ]
    faixas_ordem = ['00-25', '26-35', '36-45', '46-55', '56-65', '65+']
    etaria_map = {r["faixa"]: r["total"] for r in rows_etaria}
    ocorrencias_por_faixa_etaria = [
        {"faixa": f, "total": etaria_map.get(f, 0)}
        for f in faixas_ordem
    ]

    tmpl = "m_quadro.html" if "/m/" in request.path else "tracks_quadro.html"
    return render_template(tmpl,
                           ocorrencias_por_dia=ocorrencias_por_dia,
                           ocorrencias_por_hora=ocorrencias_por_hora,
                           ocorrencias_por_pessoa=ocorrencias_por_pessoa,
                           ocorrencias_por_faixa_etaria=ocorrencias_por_faixa_etaria,
                           permanencia_media=permanencia_media,
                           faturamento_por_dia=faturamento_por_dia,
                           top10_produtos=top10_produtos,
                           d_ini=d_ini, d_fim=d_fim,
                           h_ini=h_ini, h_fim=h_fim,
                           p_ini=p_ini, p_fim=p_fim,
                           e_ini=e_ini, e_fim=e_fim,
                           perm_ini=perm_ini, perm_fim=perm_fim,
                           genero_por_dia=genero_por_dia,
                           gd_ini=gd_ini, gd_fim=gd_fim,
                           fat_ini=fat_ini, fat_fim=fat_fim,
                           top_ini=top_ini, top_fim=top_fim)


@tracks_bp.route("/tracks/dados")
def tracks_dados():
    _, cameras = _carregar_cameras()
    return render_template("tracks_dados.html", cameras=cameras)


def _pct(parte, total):
    return round(100.0 * parte / total, 1) if total else 0.0


# Quantidade de semanas (ISO, segunda a domingo) dos gráficos semanais do Relatório
SEMANAS_RELATORIO = 8


@tracks_bp.route("/tracks/relatorios")
def tracks_relatorios():
    """Relatório estatístico de coletas, duplicatas e anomalias num período (default: últimos 7 dias).
    Totais vêm de daily_collection_stats/daily_people_stats, pessoas coletadas de collection_person_log e
    os casos de quality_events — nada disso encolhe quando coletas/pessoas são excluídas (tratamento, Limpeza)."""
    hoje = hoje_local()
    try:
        data_ini = date.fromisoformat(request.args.get("data_ini", "").strip())
    except ValueError:
        data_ini = hoje - timedelta(days=6)
    try:
        data_fim = date.fromisoformat(request.args.get("data_fim", "").strip())
    except ValueError:
        data_fim = hoje
    if data_ini > data_fim:
        data_ini, data_fim = data_fim, data_ini
    try:
        loja_sel = int(request.args.get("store") or 0)
    except ValueError:
        loja_sel = 0
    if loja_sel not in STORE_NAME_MAP:
        loja_sel = 0
    cameras_map = {c["id_camera"]: c.get("camera") or str(c["id_camera"]) for c in CAMERAS_COMPLETO if c.get("id_camera") is not None}
    try:
        cam_sel = int(request.args.get("camera") or 0)
    except ValueError:
        cam_sel = 0
    if cam_sel not in cameras_map or (loja_sel and CAMERA_STORE_MAP.get(cam_sel) != loja_sel):
        cam_sel = 0
    periodo = (data_ini, data_fim + timedelta(days=1))
    periodo_dias = (data_ini, data_fim)
    # Loja de um evento de quality_events (alias q): a gravada no evento, senão a da câmera; 0 = desconhecida
    loja_q = "COALESCE(q.store_id, (SELECT c.store_id FROM cameras c WHERE c.camera_id = q.camera_id), 0)"
    filtro_q = f"AND (%s = 0 OR {loja_q} = %s) AND (%s = 0 OR COALESCE(q.camera_id, 0) = %s)"
    fparams = (loja_sel, loja_sel, cam_sel, cam_sel)

    # Gráficos semanais: as últimas 8 semanas ISO (segunda a domingo) até a semana de hoje, independentes
    # do período escolhido (mas respeitam loja/câmera). A semana atual entra parcial.
    sem_ini = hoje - timedelta(days=hoje.weekday() + 7 * (SEMANAS_RELATORIO - 1))
    periodo_sem = (sem_ini, hoje)

    def _coletas_brutas(cur, dias_ini_fim):
        cur.execute(
            """
            SELECT stat_date AS dia, store_id, camera_id, records AS coletas
            FROM daily_collection_stats WHERE stat_date BETWEEN %s AND %s
            """,
            dias_ini_fim,
        )
        return cur.fetchall()

    def _loja_coleta(l):
        """Loja de uma linha de daily_collection_stats (a gravada, senão a da câmera), ou None se fora do filtro."""
        loja = l["store_id"] or CAMERA_STORE_MAP.get(l["camera_id"]) or 0
        if (loja_sel and loja != loja_sel) or (cam_sel and l["camera_id"] != cam_sel):
            return None
        return loja

    def _cadastros_por_dia(cur, dias_ini_fim):
        if loja_sel or cam_sel:
            # daily_people_stats não tem loja/câmera: as da 1a coleta da pessoa (collection_person_log);
            # dia = criação do cadastro (ou a 1a coleta, se o cadastro já foi excluído)
            cur.execute(
                """
                SELECT dia, COUNT(*) AS people_created FROM (
                    SELECT DISTINCT ON (l.person_id) l.person_id, l.store_id, l.camera_id,
                           COALESCE(p.created_at::date, l.collected_on) AS dia
                    FROM collection_person_log l
                    LEFT JOIN people p ON p.person_id = l.person_id
                    ORDER BY l.person_id, l.collected_on, l.log_id
                ) x
                WHERE (%s = 0 OR store_id = %s) AND (%s = 0 OR camera_id = %s) AND dia BETWEEN %s AND %s
                GROUP BY dia
                """,
                (*fparams, *dias_ini_fim),
            )
        else:
            cur.execute(
                "SELECT stat_date AS dia, people_created FROM daily_people_stats WHERE stat_date BETWEEN %s AND %s",
                dias_ini_fim,
            )
        return {r["dia"]: r["people_created"] for r in cur.fetchall()}

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        # Volume total (base de comparação), por dia/loja/câmera
        linhas_total = _coletas_brutas(cursor, periodo_dias)
        cadastros_dia = _cadastros_por_dia(cursor, periodo_dias)

        # Últimas 8 semanas: coletas, novos cadastros, intrusos (dia da coleta) e duplicatas (dia de
        # criação do cadastro duplicado) — mesmas fontes e critérios do resto do relatório
        linhas_total_sem = _coletas_brutas(cursor, periodo_sem)
        cadastros_dia_sem = _cadastros_por_dia(cursor, periodo_sem)
        cursor.execute(
            f"""
            SELECT q.occurred_on AS dia,
                   COUNT(*) FILTER (WHERE q.event_type = 'intruso') AS intruso,
                   COUNT(*) FILTER (WHERE q.event_type = 'duplicata') AS duplicatas
            FROM quality_events q
            WHERE q.event_type IN ('intruso', 'duplicata') AND q.occurred_on BETWEEN %s AND %s {filtro_q}
            GROUP BY 1
            """,
            (*periodo_sem, *fparams),
        )
        eventos_dia_sem = {r["dia"]: r for r in cursor.fetchall()}

        # Anomalias (histórico permanente), pelo dia da coleta
        cursor.execute(
            f"""
            SELECT q.occurred_on AS dia, {loja_q} AS store_id, COALESCE(q.camera_id, 0) AS camera_id,
                   q.person_type_id AS flag,
                   COUNT(*) FILTER (WHERE q.event_type = 'intruso') AS intruso,
                   COUNT(*) FILTER (WHERE q.event_type = 'indesejada') AS indesejada
            FROM quality_events q
            WHERE q.event_type IN ('intruso', 'indesejada') AND q.occurred_on BETWEEN %s AND %s {filtro_q}
            GROUP BY 1, 2, 3, 4
            """,
            (*periodo_dias, *fparams),
        )
        linhas_anom = cursor.fetchall()
        cursor.execute(
            f"""
            SELECT COUNT(*) AS ambas FROM (
                SELECT q.detection_record_id FROM quality_events q
                WHERE q.event_type IN ('intruso', 'indesejada') AND q.occurred_on BETWEEN %s AND %s {filtro_q}
                GROUP BY 1 HAVING COUNT(DISTINCT q.event_type) = 2
            ) x
            """,
            (*periodo_dias, *fparams),
        )
        ambas = cursor.fetchone()["ambas"]

        # Duplicatas (histórico permanente), pelo dia de criação do cadastro duplicado
        cursor.execute(
            f"""
            SELECT q.occurred_on AS dia, COUNT(*) AS duplicatas
            FROM quality_events q WHERE q.event_type = 'duplicata' AND q.occurred_on BETWEEN %s AND %s {filtro_q}
            GROUP BY 1
            """,
            (*periodo_dias, *fparams),
        )
        dup_dia = {r["dia"]: r["duplicatas"] for r in cursor.fetchall()}

        # Situação do tratamento dos casos do período
        cursor.execute(
            f"""
            SELECT q.event_type AS tipo, q.treatment AS tratamento, COUNT(*) AS n
            FROM quality_events q WHERE q.occurred_on BETWEEN %s AND %s {filtro_q}
            GROUP BY 1, 2
            """,
            (*periodo_dias, *fparams),
        )
        linhas_trat = cursor.fetchall()

        # Pessoas coletadas (collection_person_log: não encolhe com exclusões). Cada cadastro é resolvido
        # pra pessoa real: principal atual, ou destino/principal do evento de duplicata se já foi juntado
        # ou excluído. Coleta de Intruso excluída não conta (não se sabe de quem era).
        cursor.execute(
            """
            WITH l AS (
                SELECT l.collected_on AS dia, l.person_id
                FROM collection_person_log l
                WHERE l.collected_on BETWEEN %s AND %s AND (%s = 0 OR l.store_id = %s)
                  AND (%s = 0 OR l.camera_id = %s)
                  AND NOT EXISTS (SELECT 1 FROM quality_events q
                                  WHERE q.event_type = 'intruso' AND q.detection_record_id = l.detection_record_id
                                    AND q.treatment IN ('coleta_excluida', 'coleta_removida'))
            ), canon AS (
                SELECT x.person_id, COALESCE(p2.duplicate_of_person_id, x.c0, x.person_id) AS real_id
                FROM (
                    SELECT DISTINCT l.person_id,
                           COALESCE(p.duplicate_of_person_id, p.person_id,
                                    (SELECT COALESCE(q.target_person_id, q.principal_person_id)
                                     FROM quality_events q
                                     WHERE q.event_type = 'duplicata' AND q.person_id = l.person_id
                                     ORDER BY q.treated_at DESC NULLS LAST LIMIT 1)) AS c0
                    FROM l LEFT JOIN people p ON p.person_id = l.person_id
                ) x
                LEFT JOIN people p2 ON p2.person_id = x.c0
            )
            SELECT l.dia, l.person_id, c.real_id,
                   COALESCE(po.person_type_id, pr.person_type_id) AS flag, COUNT(*) AS coletas
            FROM l
            JOIN canon c ON c.person_id = l.person_id
            LEFT JOIN people po ON po.person_id = l.person_id
            LEFT JOIN people pr ON pr.person_id = c.real_id
            GROUP BY 1, 2, 3, 4
            """,
            (*periodo_dias, *fparams),
        )
        linhas_pessoas = cursor.fetchall()
        pessoas_dia, flags_vivas = {}, {}
        for r in linhas_pessoas:
            pessoas_dia.setdefault(r["dia"], set()).add(r["person_id"])
            f = flags_vivas.setdefault(r["flag"], {"coletas": 0, "pessoas": set()})
            f["coletas"] += r["coletas"]
            f["pessoas"].add(r["person_id"])
        pessoas_dia = {k: len(v) for k, v in pessoas_dia.items()}
        for f in flags_vivas.values():
            f["pessoas"] = len(f["pessoas"])
        distintos = {"pessoas": len({r["person_id"] for r in linhas_pessoas}),
                     "pessoas_unicas": len({r["real_id"] for r in linhas_pessoas})}

        # Duplicatas: estado atual dos grupos e coletas de cada grupo no período
        cursor.execute(
            """
            SELECT COUNT(DISTINCT duplicate_of_person_id) AS grupos, COUNT(*) AS duplicadas
            FROM people WHERE duplicate_of_person_id IS NOT NULL
            """
        )
        dup_total = cursor.fetchone()
        cursor.execute(
            """
            SELECT g.principal AS id_unico, pp.full_name AS nome,
                   (SELECT COUNT(*) FROM people d WHERE d.duplicate_of_person_id = g.principal) AS n_duplicatas,
                   COUNT(*) AS coletas,
                   COUNT(*) FILTER (WHERE r.person_id <> g.principal) AS coletas_em_duplicatas
            FROM (SELECT person_id, COALESCE(duplicate_of_person_id, person_id) AS principal FROM people) g
            JOIN people pp ON pp.person_id = g.principal
            JOIN detection_records r ON r.person_id = g.person_id
                                    AND r.created_at >= %s AND r.created_at < %s
            WHERE EXISTS (SELECT 1 FROM people d WHERE d.duplicate_of_person_id = g.principal)
              AND (%s = 0 OR COALESCE(r.store_id, (SELECT c.store_id FROM cameras c
                                                   WHERE c.camera_id = r.camera_id), 0) = %s)
              AND (%s = 0 OR COALESCE(r.camera_id, 0) = %s)
            GROUP BY g.principal, pp.full_name
            ORDER BY coletas DESC
            """,
            (*periodo, *fparams),
        )
        grupos_periodo = cursor.fetchall()

        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    campos = ("coletas", "intruso", "indesejada")

    def _vazio():
        return dict.fromkeys(campos, 0)

    totais = _vazio()
    por_dia, por_camera, por_loja, por_flag = {}, {}, {}, {}

    def _somar(chaves, valores):
        dia, loja, camera = chaves
        for alvo in (totais, por_dia.setdefault(dia, _vazio()), por_camera.setdefault(camera, _vazio()),
                     por_loja.setdefault(loja, _vazio())):
            for k, v in valores.items():
                alvo[k] += v

    cams_com_coleta = {l["camera_id"] for l in linhas_total if l["coletas"]}
    for l in linhas_total:
        loja = _loja_coleta(l)
        if loja is None:
            continue
        _somar((l["dia"], loja, l["camera_id"]), {"coletas": l["coletas"]})

    # Últimas 8 semanas, agregadas por semana ISO (segunda a domingo)
    semanas = []
    for i in range(SEMANAS_RELATORIO):
        ini = sem_ini + timedelta(weeks=i)
        ano, num, _ = ini.isocalendar()
        semanas.append({"ini": ini, "rotulo": f"S{num:02d}/{ano}",
                        "periodo": f"{ini.strftime('%d/%m')} a {(ini + timedelta(days=6)).strftime('%d/%m')}",
                        "parcial": ini + timedelta(days=6) > hoje,
                        "coletas": 0, "intruso": 0, "cadastros": 0, "duplicatas": 0})

    def _semana(dia):
        return semanas[(dia - sem_ini).days // 7]

    for l in linhas_total_sem:
        if _loja_coleta(l) is not None:
            _semana(l["dia"])["coletas"] += l["coletas"]
    for dia, n in cadastros_dia_sem.items():
        _semana(dia)["cadastros"] += n
    for dia, r in eventos_dia_sem.items():
        _semana(dia)["intruso"] += r["intruso"]
        _semana(dia)["duplicatas"] += r["duplicatas"]
    for s in semanas:
        s["pct_intruso"] = _pct(s["intruso"], s["coletas"])
        s["pct_duplicatas"] = _pct(s["duplicatas"], s["cadastros"])
        del s["ini"]
    max_sem = {k: max([s[k] for s in semanas] + [0]) for k in
               ("coletas", "intruso", "pct_intruso", "cadastros", "duplicatas", "pct_duplicatas")}
    for l in linhas_anom:
        loja = l["store_id"] or CAMERA_STORE_MAP.get(l["camera_id"]) or 0
        _somar((l["dia"], loja, l["camera_id"]), {"intruso": l["intruso"], "indesejada": l["indesejada"]})
        f = por_flag.setdefault(l["flag"], {"intruso": 0, "indesejada": 0})
        f["intruso"] += l["intruso"]
        f["indesejada"] += l["indesejada"]

    dias_semana = ["Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom"]
    dias = []
    d = data_ini
    while d <= data_fim:
        dias.append({"data": d.strftime("%d/%m"), "dia_semana": dias_semana[d.weekday()],
                     "pessoas": pessoas_dia.get(d, 0), "cadastros": cadastros_dia.get(d, 0),
                     "duplicatas": dup_dia.get(d, 0), **por_dia.get(d, _vazio())})
        d += timedelta(days=1)

    flag_map = {"C": "Cliente", "A": "Anônimo", "F": "Franqueado", "E": "Empregado", "K": "Criança", "P": "Prestador"}

    def _recorte(dic, rotulo):
        out = [{"chave": k, "rotulo": rotulo(k), **v,
                "pct_intruso": _pct(v["intruso"], v["coletas"]),
                "pct_indesejada": _pct(v["indesejada"], v["coletas"])} for k, v in dic.items()]
        return sorted(out, key=lambda x: -x["coletas"])

    def _rotulo_camera(k):
        if not k:
            return "Sem câmera"
        loja = CAMERA_STORE_NAME_MAP.get(k)
        return (cameras_map.get(k) or f"Câm. {k}") + (f" · {loja}" if loja else "")

    lojas = _recorte(por_loja, lambda k: STORE_NAME_MAP.get(k, f"Loja {k}") if k else "Sem loja")
    cameras = _recorte(por_camera, _rotulo_camera)
    flags = []
    for k in set(flags_vivas) | set(por_flag):
        viva, anom = flags_vivas.get(k, {}), por_flag.get(k, {})
        flags.append({"rotulo": flag_map.get(k, k) if k else "Sem pessoa",
                      "coletas": viva.get("coletas", 0), "pessoas": viva.get("pessoas", 0),
                      "intruso": anom.get("intruso", 0), "indesejada": anom.get("indesejada", 0)})
    flags.sort(key=lambda x: -x["coletas"])

    # Tratamento: uma linha por tipo, colunas só pros tratamentos que aparecem
    ordem_trat = ["pendente", "coleta_excluida", "vinculada", "nova_pessoa", "juntada",
                  "pessoa_excluida", "mantida", "coleta_removida", "pessoa_removida"]
    rotulos_trat = {
        "pendente": "Pendente", "coleta_excluida": "Coleta excluída", "vinculada": "Vinculada a outra pessoa",
        "nova_pessoa": "Nova pessoa", "juntada": "Juntada", "pessoa_excluida": "Cadastro excluído",
        "mantida": "Mantida", "coleta_removida": "Coleta removida (Limpeza/outro)",
        "pessoa_removida": "Cadastro removido (outro)",
    }
    trat = {}
    for l in linhas_trat:
        trat.setdefault(l["tipo"], {})[l["tratamento"]] = l["n"]
    colunas_trat = [t for t in ordem_trat if t == "pendente" or any(t in v for v in trat.values())]
    tratamento = []
    for tipo, rotulo in (("intruso", "Intruso"), ("indesejada", "Indesejada"), ("duplicata", "Duplicata")):
        v = trat.get(tipo, {})
        total = sum(v.values())
        tratamento.append({"rotulo": rotulo, "total": total, "valores": [v.get(t, 0) for t in colunas_trat],
                           "pct_tratado": _pct(total - v.get("pendente", 0), total)})

    n_dias = (data_fim - data_ini).days + 1
    total_duplicatas = sum(dup_dia.values())
    total_cadastros = sum(cadastros_dia.values())
    resumo = {
        **totais,
        "ambas": ambas,
        "pct_ambas": _pct(ambas, totais["coletas"]),
        "pessoas": distintos["pessoas"],
        "pessoas_unicas": distintos["pessoas_unicas"],
        "media_dia": round(totais["coletas"] / n_dias, 1),
        "pct_intruso": _pct(totais["intruso"], totais["coletas"]),
        "pct_indesejada": _pct(totais["indesejada"], totais["coletas"]),
        "novas": total_cadastros,
        "duplicatas_periodo": total_duplicatas,
        "pct_duplicatas": _pct(total_duplicatas, total_cadastros),
        "grupos": dup_total["grupos"],
        "duplicadas": dup_total["duplicadas"],
        "coletas_em_duplicatas": sum(g["coletas_em_duplicatas"] for g in grupos_periodo),
    }
    return render_template(
        "tracks_relatorios.html",
        data_ini=data_ini.isoformat(), data_fim=data_fim.isoformat(),
        loja_sel=loja_sel, loja_nome=STORE_NAME_MAP.get(loja_sel, ""),
        stores_list=[{"store_id": sid, "nome": nome} for sid, nome in sorted(STORE_NAME_MAP.items())],
        cam_sel=cam_sel, cam_nome=_rotulo_camera(cam_sel) if cam_sel else "",
        # Só câmeras com coleta no período (e a escolhida, mesmo sem coleta), da loja escolhida
        cameras_list=sorted(({"id": k, "nome": _rotulo_camera(k)} for k in cameras_map
                             if (k == cam_sel or k in cams_com_coleta)
                             and (not loja_sel or CAMERA_STORE_MAP.get(k) == loja_sel)), key=lambda c: c["nome"]),
        periodo_br=f"{data_ini.strftime('%d/%m/%Y')} a {data_fim.strftime('%d/%m/%Y')}", n_dias=n_dias,
        resumo=resumo, dias=dias, max_dia=max([x["coletas"] for x in dias] + [1]),
        lojas=lojas, cameras=cameras, flags=flags, grupos=grupos_periodo,
        tratamento=tratamento, colunas_trat=[rotulos_trat[t] for t in colunas_trat],
        semanas=semanas, max_sem=max_sem,
    )


ANOMALIAS_POR_PAGINA = 50


@tracks_bp.route("/tracks/anomalias")
def tracks_anomalias():
    """Ocorrências marcadas como Intruso e/ou Indesejada coletadas num dia (default: hoje), ou,
    com ?todas=1, de todas as datas (paginado de ANOMALIAS_POR_PAGINA em ANOMALIAS_POR_PAGINA)."""
    todas = request.args.get("todas") == "1"
    try:
        dia = date.fromisoformat(request.args.get("data", "").strip())
    except ValueError:
        dia = hoje_local()
    try:
        pagina = max(1, int(request.args.get("pagina", 1)))
    except ValueError:
        pagina = 1
    tipo = request.args.get("tipo", "").strip()
    cond_tipo = {"intruso": "r.is_intruder", "indesejada": "r.is_unwanted"}.get(tipo, "(r.is_intruder OR r.is_unwanted)")
    if tipo not in ("intruso", "indesejada"):
        tipo = ""

    if todas:
        cond_data, params_data = "TRUE", ()
    else:
        cond_data, params_data = "r.created_at >= %s AND r.created_at < %s", (dia, dia + timedelta(days=1))

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(
            f"""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE r.is_intruder) AS intruso,
                   COUNT(*) FILTER (WHERE r.is_unwanted) AS indesejada
            FROM detection_records r
            WHERE {cond_data} AND {cond_tipo}
            """,
            params_data,
        )
        totais = dict(cursor.fetchone())
        total_paginas = max(1, -(-totais["total"] // ANOMALIAS_POR_PAGINA)) if todas else 1
        pagina = min(pagina, total_paginas) if todas else 1
        limite = f"LIMIT {ANOMALIAS_POR_PAGINA} OFFSET {(pagina - 1) * ANOMALIAS_POR_PAGINA}" if todas else ""
        cursor.execute(
            f"""
            SELECT r.detection_record_id AS id, r.image_path, r.created_at, r.camera_id,
                   r.detection_score, r.recognition_score,
                   r.is_intruder AS intruso, r.is_unwanted AS indesejada,
                   r.person_id AS id_unico, p.full_name AS nome, p.nickname AS apelido,
                   p.person_type_id AS flag,
                   (SELECT b.image_path FROM detection_records b
                    WHERE b.track_id = p.reference_track_id AND b.person_id = p.person_id
                      AND b.image_path IS NOT NULL
                    ORDER BY b.created_at DESC LIMIT 1) AS base_image_path
            FROM detection_records r
            LEFT JOIN people p ON p.person_id = r.person_id
            WHERE {cond_data} AND {cond_tipo}
            ORDER BY r.created_at DESC, r.detection_record_id DESC
            {limite}
            """,
            params_data,
        )
        rows = cursor.fetchall()
        # Histórico (quality_events): inclui o que já foi tratado e não aparece mais na lista
        cursor.execute(
            f"""
            SELECT COUNT(*) AS marcadas, COUNT(*) FILTER (WHERE treatment <> 'pendente') AS tratadas
            FROM quality_events
            WHERE {"TRUE" if todas else "occurred_on = %s"} AND event_type IN ('intruso', 'indesejada')
            """,
            () if todas else (dia,),
        )
        historico = cursor.fetchone()
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    cameras_map = {c["id_camera"]: c.get("camera") or str(c["id_camera"]) for c in CAMERAS_COMPLETO if c.get("id_camera") is not None}
    casos = []
    for r in rows:
        casos.append({
            "id":         r["id"],
            "image_url":  HEIMDALL_IMAGE_BASE + r["image_path"] if r["image_path"] else None,
            "base_url":   HEIMDALL_IMAGE_BASE + r["base_image_path"] if r["base_image_path"] else None,
            "hora":       r["created_at"].strftime("%d/%m/%Y %H:%M:%S" if todas else "%H:%M:%S") if r["created_at"] else "—",
            "data":       r["created_at"].date().isoformat() if r["created_at"] else "",
            "camera":     cameras_map.get(r["camera_id"]) or (f"Câm. {r['camera_id']}" if r["camera_id"] else "—"),
            "loja":       CAMERA_STORE_NAME_MAP.get(r["camera_id"], ""),
            "face_det_score":    fmt_score_nd(r["detection_score"])   if r["detection_score"]   is not None else None,
            "recognition_score": fmt_score_nd(r["recognition_score"]) if r["recognition_score"] is not None else None,
            "intruso":    r["intruso"],
            "indesejada": r["indesejada"],
            "id_unico":   r["id_unico"],
            "nome":       r["nome"],
            "apelido":    r["apelido"],
            "flag":       r["flag"],
        })
    indesejadas_exibidas = sum(1 for c in casos if c["indesejada"])
    intrusas_exibidas = sum(1 for c in casos if c["intruso"])
    return render_template("tracks_anomalias.html", casos=casos, totais=totais, historico=historico,
                           data=dia.isoformat(), data_br=dia.strftime("%d/%m/%Y"), tipo=tipo,
                           todas=todas, pagina=pagina, total_paginas=total_paginas,
                           indesejadas_exibidas=indesejadas_exibidas,
                           intrusas_exibidas=intrusas_exibidas)


# ---- Sugestões automáticas de duplicatas (faciais.duplicate_suggestions) ----
# Para cada pessoa do escopo, consulta o Heimdall com a foto base (reference_track_id) e vê de quem
# são as coletas que casaram (face_recgn_score >= DUP_SUGESTAO_SCORE). Coletas de OUTRA pessoa (fora
# do grupo de duplicatas dela) viram um par sugerido. Roda em thread (≈1,4s por pessoa).

_sug_lock = threading.Lock()
_sug_estado = {"rodando": False}


def _buscar_sugestoes_duplicatas(dias):
    """dias = só pessoas cadastradas nos últimos N dias; None = todas."""
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        filtro = "AND created_at >= %s" if dias else ""
        params = [hoje_local() - timedelta(days=dias)] if dias else []
        cursor.execute(f"""SELECT person_id, reference_track_id FROM people
                           WHERE reference_track_id IS NOT NULL {filtro} ORDER BY person_id DESC""", params)
        pessoas = cursor.fetchall()
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)
    _sug_estado.update(total=len(pessoas))

    for p in pessoas:
        pid = p["person_id"]
        data, erro = query_heimdall(str(p["reference_track_id"]), log=False)
        if erro:
            _sug_estado["erros"] += 1
        tracks_score = {}
        for m in (data or {}).get("matches") or []:
            try:
                s = float(m.get("face_recgn_score") or 0)
            except (TypeError, ValueError):
                continue
            tid = m.get("track_id")
            if tid and s >= DUP_SUGESTAO_SCORE and s > tracks_score.get(tid, 0):
                tracks_score[tid] = s
        if tracks_score:
            conn = get_faciais_conn()
            try:
                cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                cursor.execute(
                    """SELECT DISTINCT r.track_id, r.person_id, COALESCE(o.duplicate_of_person_id, o.person_id) AS grupo
                       FROM detection_records r JOIN people o ON o.person_id = r.person_id
                       WHERE r.track_id = ANY(%s)""",
                    (list(tracks_score),),
                )
                linhas = cursor.fetchall()
                cursor.execute("SELECT COALESCE(duplicate_of_person_id, person_id) AS grupo FROM people WHERE person_id = %s",
                               (pid,))
                meu = cursor.fetchone()
                outros = {}  # person_id -> [score máximo, nº de tracks]
                for r in linhas:
                    if meu is None or r["person_id"] == pid or r["grupo"] == meu["grupo"]:
                        continue
                    o = outros.setdefault(r["person_id"], [0, 0])
                    o[0] = max(o[0], tracks_score[r["track_id"]])
                    o[1] += 1
                for outro, (score, n) in outros.items():
                    a, b = sorted((pid, outro))
                    cursor.execute(
                        """INSERT INTO duplicate_suggestions (person_a_id, person_b_id, score, matched_records)
                           VALUES (%s, %s, %s, %s)
                           ON CONFLICT (person_a_id, person_b_id) DO UPDATE
                             SET score = GREATEST(duplicate_suggestions.score, EXCLUDED.score),
                                 matched_records = GREATEST(duplicate_suggestions.matched_records, EXCLUDED.matched_records),
                                 updated_at = now()
                             WHERE duplicate_suggestions.status = 'pendente'
                           RETURNING (xmax = 0) AS nova""",
                        (a, b, round(score, 4), n),
                    )
                    row = cursor.fetchone()
                    if row and row["nova"]:
                        _sug_estado["novas"] += 1
                conn.commit()
                cursor.close()
            except Exception:
                conn.rollback()
                _sug_estado["erros"] += 1
            finally:
                release_faciais_conn(conn)
        _sug_estado["processadas"] += 1


def _rodar_busca_sugestoes(dias):
    try:
        _buscar_sugestoes_duplicatas(dias)
        _sug_estado["resultado"] = "ok"
    except Exception as e:  # noqa: BLE001 — registra e libera a flag
        _sug_estado["resultado"] = f"erro: {e}"
    finally:
        _sug_estado["fim"] = agora_local().strftime("%d/%m/%Y %H:%M:%S")
        _sug_estado["rodando"] = False
        trace("SISTEMA", f"duplicatas: busca de sugestões terminou ({_sug_estado.get('processadas')} pessoa(s), "
                         f"{_sug_estado.get('novas')} sugestão(ões) nova(s), {_sug_estado.get('erros')} erro(s))")


@tracks_bp.route("/tracks/api/duplicatas/sugestoes/buscar", methods=["POST"])
def buscar_sugestoes_duplicatas():
    """Dispara a busca em background. Body: {dias: N} (só cadastros dos últimos N dias) ou {dias: null} (todos)."""
    data = request.get_json(silent=True) or {}
    dias = data.get("dias")
    try:
        dias = int(dias) if dias not in (None, "", 0, "0") else None
    except (TypeError, ValueError):
        return jsonify({"error": "dias inválido"}), 400
    with _sug_lock:
        if _sug_estado.get("rodando"):
            return jsonify({"error": "Busca já em andamento"}), 409
        _sug_estado.clear()
        _sug_estado.update(rodando=True, dias=dias, total=None, processadas=0, novas=0, erros=0,
                           inicio=agora_local().strftime("%d/%m/%Y %H:%M:%S"), fim=None, resultado=None)
    threading.Thread(target=_rodar_busca_sugestoes, args=(dias,), daemon=True).start()
    trace("SISTEMA", f"duplicatas: busca de sugestões iniciada ({'últimos ' + str(dias) + ' dias' if dias else 'todos os cadastros'})")
    return jsonify({"success": True})


@tracks_bp.route("/tracks/api/duplicatas/sugestoes/status")
def status_sugestoes_duplicatas():
    return jsonify(dict(_sug_estado))


@tracks_bp.route("/tracks/api/duplicatas/sugestoes/<int:sid>", methods=["POST"])
def decidir_sugestao_duplicata(sid):
    """Body: {acao: 'confirmar' | 'rejeitar'}. Confirmar vincula o par como duplicata (o cadastro de menor
    ID, ou o grupo dele, fica como principal); rejeitar faz o par nunca mais ser sugerido."""
    acao = (request.get_json(silent=True) or {}).get("acao")
    if acao not in ("confirmar", "rejeitar"):
        return jsonify({"error": "acao deve ser confirmar ou rejeitar"}), 400
    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute("SELECT person_a_id, person_b_id, status FROM duplicate_suggestions WHERE suggestion_id = %s FOR UPDATE",
                       (sid,))
        s = cursor.fetchone()
        if s is None:
            cursor.close()
            return jsonify({"error": "Sugestão não encontrada (uma das pessoas pode ter sido excluída)"}), 404
        principal = None
        if acao == "confirmar":
            principal, erro, status = _vincular_ao_grupo(cursor, s["person_a_id"], [s["person_b_id"]])
            if erro and status != 400:   # 400 = já estão no mesmo grupo: só marca como confirmada
                conn.rollback()
                cursor.close()
                return jsonify({"error": erro}), status
        cursor.execute("UPDATE duplicate_suggestions SET status = %s, decided_at = now(), updated_at = now() WHERE suggestion_id = %s",
                       ("confirmada" if acao == "confirmar" else "rejeitada", sid))
        conn.commit()
        cursor.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_faciais_conn(conn)
    return jsonify({"success": True, "principal": principal})


def _sugestoes_pendentes(cursor):
    """Pares pendentes cujas pessoas ainda não estão no mesmo grupo, maior score primeiro."""
    cursor.execute(
        """
        SELECT s.suggestion_id, s.score, s.matched_records, s.updated_at, s.person_a_id, s.person_b_id
        FROM duplicate_suggestions s
        JOIN people a ON a.person_id = s.person_a_id
        JOIN people b ON b.person_id = s.person_b_id
        WHERE s.status = 'pendente'
          AND COALESCE(a.duplicate_of_person_id, a.person_id) <> COALESCE(b.duplicate_of_person_id, b.person_id)
        ORDER BY s.score DESC, s.matched_records DESC
        LIMIT 200
        """
    )
    sugestoes = cursor.fetchall()
    ids = sorted({s["person_a_id"] for s in sugestoes} | {s["person_b_id"] for s in sugestoes})
    pessoas = {}
    if ids:
        cursor.execute(
            """
            SELECT p.person_id AS id_unico, p.full_name AS nome, p.nickname AS apelido, p.person_type_id AS flag,
                   p.created_at, p.duplicate_of_person_id AS duplicata_de, c.coletas, c.ultima_coleta,
                   (SELECT r.image_path FROM detection_records r
                    WHERE r.track_id = p.reference_track_id AND r.image_path IS NOT NULL
                    ORDER BY r.detection_score DESC LIMIT 1) AS image_path
            FROM people p
            LEFT JOIN LATERAL (SELECT COUNT(*) AS coletas, MAX(r.created_at) AS ultima_coleta
                               FROM detection_records r WHERE r.person_id = p.person_id) c ON TRUE
            WHERE p.person_id = ANY(%s)
            """,
            (ids,),
        )
        for r in cursor.fetchall():
            pessoas[r["id_unico"]] = {
                "id_unico": r["id_unico"], "nome": r["nome"], "apelido": r["apelido"], "flag": r["flag"],
                "duplicata_de": r["duplicata_de"],
                "foto": HEIMDALL_IMAGE_BASE + r["image_path"] if r["image_path"] else None,
                "cadastro": r["created_at"].strftime("%d/%m/%Y") if r["created_at"] else "—",
                "coletas": r["coletas"] or 0,
                "ultima_coleta": fmt_timestamp(r["ultima_coleta"]) if r["ultima_coleta"] else "—",
            }
    return [{"id": s["suggestion_id"], "score": float(s["score"]), "score_fmt": fmt_score(s["score"]),
             "tracks": s["matched_records"], "a": pessoas[s["person_a_id"]], "b": pessoas[s["person_b_id"]]}
            for s in sugestoes if s["person_a_id"] in pessoas and s["person_b_id"] in pessoas]


@tracks_bp.route("/tracks/duplicatas")
def tracks_duplicatas():
    """Grupos de duplicatas (principal + cadastros vinculados a ele). Filtro opcional ?q= por ID
    ou nome/apelido de qualquer membro do grupo."""
    q = request.args.get("q", "").strip()

    conn = get_faciais_conn()
    try:
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(
            """
            WITH grupos AS (
                SELECT DISTINCT duplicate_of_person_id AS principal
                FROM people WHERE duplicate_of_person_id IS NOT NULL
            )
            SELECT g.principal, p.person_id AS id_unico, p.full_name AS nome, p.nickname AS apelido,
                   p.person_type_id AS flag, p.created_at,
                   c.coletas, c.ultima_coleta,
                   (SELECT COUNT(*) FROM person_purchases pp WHERE pp.person_id = p.person_id)
                 + (SELECT COUNT(*) FROM manual_purchase_links m WHERE m.person_id = p.person_id) AS compras,
                   (SELECT q.treatment FROM quality_events q
                    WHERE q.event_type = 'duplicata' AND q.person_id = p.person_id
                      AND q.treatment IN ('pendente', 'mantida')) AS situacao,
                   (SELECT r.image_path FROM detection_records r
                    WHERE r.track_id = p.reference_track_id AND r.image_path IS NOT NULL
                    ORDER BY r.detection_score DESC LIMIT 1) AS image_path
            FROM grupos g
            JOIN people p ON p.person_id = g.principal OR p.duplicate_of_person_id = g.principal
            LEFT JOIN LATERAL (
                SELECT COUNT(*) AS coletas, MAX(r.created_at) AS ultima_coleta
                FROM detection_records r WHERE r.person_id = p.person_id
            ) c ON TRUE
            ORDER BY g.principal, p.person_id
            """
        )
        rows = cursor.fetchall()
        sugestoes = _sugestoes_pendentes(cursor)
        cursor.close()
        conn.rollback()
    finally:
        release_faciais_conn(conn)

    grupos_dict = {}
    for r in rows:
        g = grupos_dict.setdefault(r["principal"], {"principal": None, "duplicatas": []})
        pessoa = {
            "id_unico":      r["id_unico"],
            "nome":          r["nome"],
            "apelido":       r["apelido"],
            "flag":          r["flag"],
            "foto":          HEIMDALL_IMAGE_BASE + r["image_path"] if r["image_path"] else None,
            "cadastro":      r["created_at"].strftime("%d/%m/%Y") if r["created_at"] else "—",
            "coletas":       r["coletas"] or 0,
            "ultima_coleta": fmt_timestamp(r["ultima_coleta"]) if r["ultima_coleta"] else "—",
            "_ultima":       r["ultima_coleta"],
            "compras":       r["compras"],
            "situacao":      r["situacao"],
        }
        if r["id_unico"] == r["principal"]:
            g["principal"] = pessoa
        else:
            g["duplicatas"].append(pessoa)

    grupos = []
    for principal_id, g in grupos_dict.items():
        if g["principal"] is None:
            continue
        membros = [g["principal"]] + g["duplicatas"]
        if q:
            if q.isdigit():
                if int(q) not in {m["id_unico"] for m in membros}:
                    continue
            elif not any(q.lower() in (m["nome"] or "").lower() or q.lower() in (m["apelido"] or "").lower()
                         for m in membros):
                continue
        ultimas = [m["_ultima"] for m in membros if m["_ultima"]]
        g["id_unico"] = principal_id
        g["ids"] = ",".join(str(m["id_unico"]) for m in membros)
        g["coletas"] = sum(m["coletas"] for m in membros)
        g["_ultima"] = max(ultimas) if ultimas else None
        grupos.append(g)
    # Grupos com coleta mais recente primeiro
    grupos.sort(key=lambda g: g["_ultima"] or datetime.min, reverse=True)

    if q:
        def _casa(p):
            if q.isdigit():
                return p["id_unico"] == int(q)
            return q.lower() in (p["nome"] or "").lower() or q.lower() in (p["apelido"] or "").lower()
        sugestoes = [s for s in sugestoes if _casa(s["a"]) or _casa(s["b"])]

    totais = {
        "grupos":     len(grupos),
        "duplicatas": sum(len(g["duplicatas"]) for g in grupos),
        "sugestoes":  len(sugestoes),
    }
    return render_template("tracks_duplicatas.html", grupos=grupos, totais=totais, q=q,
                           sugestoes=sugestoes, sug_estado=dict(_sug_estado), dup_sugestao_score=DUP_SUGESTAO_SCORE)


def _prefixar_urls_heatmap(resultado):
    def _proxy(path, download=False):
        if not path or not path.startswith("/"):
            return path
        full = HEATMAP_API_BASE + path
        suffix = "&dl=1" if download else ""
        return f"/camera300/tracks/heatmap/img?url={_urlquote(full, safe='')}{suffix}"

    imagem = resultado.get("imagem", {})
    for k in ("url", "download_url"):
        if imagem.get(k, "").startswith("/"):
            imagem[k] = _proxy(imagem[k], download=(k == "download_url"))
    for img in resultado.get("imagens", {}).values():
        for k in ("url", "download_url", "frame_original_url", "planta_original_url"):
            if img.get(k, "").startswith("/"):
                img[k] = _proxy(img[k], download=(k == "download_url"))


@tracks_bp.route("/tracks/heatmap")
def tracks_heatmap():
    _, cameras = _carregar_cameras()
    resultado  = None
    erro       = None
    hoje       = agora_local()
    data_ini_def  = hoje.strftime("%Y-%m-%dT09:00")
    data_fim_def  = hoje.strftime("%Y-%m-%dT18:00")
    camera_id_def = request.args.get("camera_id", "")

    camera_id = request.args.get("camera_id", "")
    data_ini  = request.args.get("data_ini", "")
    data_fim  = request.args.get("data_fim", "")

    if camera_id and data_ini and data_fim:
        try:
            dt_ini = datetime.strptime(data_ini, "%Y-%m-%dT%H:%M")
            dt_fim = datetime.strptime(data_fim, "%Y-%m-%dT%H:%M")
            payload = {
                "camera_id": int(camera_id),
                "data_ini":  dt_ini.strftime("%Y-%m-%d %H:%M:%S"),
                "data_fim":  dt_fim.strftime("%Y-%m-%d %H:%M:%S"),
            }
            resp = requests.post(
                HEATMAP_API_URL, json=payload,
                auth=HEATMAP_AUTH, timeout=60,
            )
            resp.raise_for_status()
            data = resp.json()
            if data.get("ok"):
                resultado = data["resultado"]
                _prefixar_urls_heatmap(resultado)
            else:
                erro = "A API retornou resposta negativa."
        except ValueError as exc:
            erro = f"Parâmetros inválidos: {exc}"
        except requests.RequestException as exc:
            erro = f"Erro ao consultar API de mapa de calor: {exc}"
        data_ini_def  = data_ini
        data_fim_def  = data_fim

    return render_template(
        "tracks_heatmap.html",
        cameras=cameras,
        resultado=resultado,
        erro=erro,
        data_ini_def=data_ini_def,
        data_fim_def=data_fim_def,
        camera_id_def=camera_id_def,
    )


@tracks_bp.route("/tracks/heatmap/img")
def tracks_heatmap_img():
    url = request.args.get("url", "")
    if not url.startswith(HEATMAP_API_BASE + "/"):
        return Response("Origem não permitida.", status=403, mimetype="text/plain")
    try:
        r = requests.get(url, auth=HEATMAP_AUTH, timeout=30)
        r.raise_for_status()
        content_type = r.headers.get("Content-Type", "image/png")
        filename = url.rsplit("/", 1)[-1]
        disposition = "attachment" if request.args.get("dl") else "inline"
        resp = Response(r.content, status=200, mimetype=content_type)
        resp.headers["Content-Disposition"] = f'{disposition}; filename="{filename}"'
        return resp
    except requests.RequestException as exc:
        return Response(f"Erro ao buscar imagem: {exc}", status=502, mimetype="text/plain")


@tracks_bp.route("/tracks/snapshot/<int:camera_id>")
def tracks_snapshot(camera_id):
    cam = next((c for c in CAMERAS_COMPLETO if c.get("id_camera") == camera_id), None)
    if cam is None or not cam.get("rstp"):
        return Response("Câmera não encontrada ou sem URL RTSP.", status=404, mimetype="text/plain")

    rtsp_url = cam["rstp"]
    cap = cv2.VideoCapture(rtsp_url)
    try:
        cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        ret, frame = cap.read()
        if not ret or frame is None:
            return Response("Não foi possível capturar frame.", status=502, mimetype="text/plain")
        ok, buf = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 75])
        if not ok:
            return Response("Erro ao codificar imagem.", status=500, mimetype="text/plain")
        return Response(io.BytesIO(buf.tobytes()).read(), mimetype="image/jpeg")
    finally:
        cap.release()


@tracks_bp.route("/tracks/api")
def tracks_api():
    rows = get_last_track_ids(5)
    results = []
    for row in rows:
        track_id = row["track_id"]
        data, error = query_heimdall(track_id)
        results.append({
            "track_id": track_id,
            "data": data,
            "error": error,
        })
    return jsonify(results)


_GENERO_LABEL = {"M": "Masculino", "F": "Feminino", "A": "Anônimo"}
_FLAG_LABEL   = {"C": "Cliente",   "A": "Anônimo",  "F": "Franqueado", "E": "Empregado", "K": "Criança", "P": "Prestador"}


@tracks_bp.route("/tracks/export")
def tracks_export():
    today     = hoje_local()
    week_ago  = today - timedelta(days=7)
    data_ini  = request.args.get("data_ini", week_ago.isoformat())
    data_fim  = request.args.get("data_fim", today.isoformat())
    return render_template("tracks_export.html", data_ini=data_ini, data_fim=data_fim)


@tracks_bp.route("/tracks/export/download")
def tracks_export_download():
    today    = hoje_local()
    week_ago = today - timedelta(days=7)
    data_ini = request.args.get("data_ini", week_ago.isoformat())
    data_fim = request.args.get("data_fim", today.isoformat())

    try:
        conn = get_faciais_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cursor.execute("""
                SELECT
                    r.detection_record_id       AS id,
                    r.camera_id,
                    r.created_at,
                    r.person_id                 AS id_unico,
                    p.full_name                 AS nome,
                    p.nickname                  AS apelido,
                    p.age                       AS idade,
                    p.gender_id                 AS genero,
                    p.person_type_id            AS flag,
                    tc.camera_type_name         AS tipo_camera,
                    c.camera_name               AS camera,
                    e.company_name              AS empresa
                FROM detection_records r
                LEFT JOIN people        p  ON p.person_id         = r.person_id
                LEFT JOIN cameras       c  ON c.camera_id          = r.camera_id
                LEFT JOIN camera_types  tc ON tc.camera_type_id    = c.camera_type_id
                LEFT JOIN stores        l  ON l.store_id           = c.store_id
                LEFT JOIN companies     e  ON e.company_id         = l.company_id
                WHERE DATE(r.created_at) BETWEEN %s AND %s
                ORDER BY r.created_at
            """, (data_ini, data_fim))
            rows = cursor.fetchall()
            cursor.close()
            conn.rollback()
        finally:
            release_faciais_conn(conn)
    except Exception as e:
        print(f"[export] Erro no banco: {e}")
        return Response(f"Erro ao consultar banco de dados: {e}", status=500, mimetype="text/plain")

    try:
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Registros"

        header_fill = PatternFill(patternType="solid", fgColor="1F3864")
        header_font = Font(bold=True, color="FFFFFF")
        headers = ["Ocor", "Id Cam", "DataHora", "Id Pessoa",
                   "Nome", "Apelido", "Idade", "Gênero", "Flag",
                   "Tipo Câmera", "Nome Câmera", "Empresa"]
        col_widths = [8, 8, 20, 10, 25, 15, 8, 12, 12, 15, 20, 25]

        for col_idx, (header, width) in enumerate(zip(headers, col_widths), start=1):
            cell = ws.cell(row=1, column=col_idx, value=header)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
            ws.column_dimensions[openpyxl.utils.get_column_letter(col_idx)].width = width

        for row_idx, row in enumerate(rows, start=2):
            ws.cell(row=row_idx, column=1,  value=row["id"])
            ws.cell(row=row_idx, column=2,  value=row["camera_id"])
            ws.cell(row=row_idx, column=3,  value=row["created_at"].strftime("%d/%m/%Y %H:%M:%S") if row["created_at"] else "")
            ws.cell(row=row_idx, column=4,  value=row["id_unico"])
            ws.cell(row=row_idx, column=5,  value=row["nome"] or "")
            ws.cell(row=row_idx, column=6,  value=row["apelido"] or "")
            ws.cell(row=row_idx, column=7,  value=row["idade"])
            ws.cell(row=row_idx, column=8,  value=_GENERO_LABEL.get(row["genero"], row["genero"] or ""))
            ws.cell(row=row_idx, column=9,  value=_FLAG_LABEL.get(row["flag"], row["flag"] or ""))
            ws.cell(row=row_idx, column=10, value=row["tipo_camera"] or "")
            ws.cell(row=row_idx, column=11, value=row["camera"] or "")
            ws.cell(row=row_idx, column=12, value=row["empresa"] or "")

        output = io.BytesIO()
        wb.save(output)
        xlsx_bytes = output.getvalue()
    except Exception as e:
        print(f"[export] Erro ao gerar planilha: {e}")
        return Response(f"Erro ao gerar planilha: {e}", status=500, mimetype="text/plain")

    filename = f"registros_{data_ini}_{data_fim}.xlsx"
    resp = make_response(xlsx_bytes)
    resp.headers["Content-Type"] = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    resp.headers["Content-Disposition"] = f'attachment; filename="{filename}"'
    resp.headers["Content-Length"] = len(xlsx_bytes)
    return resp


@tracks_bp.route("/tracks/caixa")
@tracks_bp.route("/m/tracks/caixa")
def tracks_caixa():
    store_id_param = request.args.get("store_id", type=int)
    data_param     = request.args.get("data")  # YYYY-MM-DD

    # Lojas com CNPJ cadastrado (únicas elegíveis para NFs Microvix), ordenadas por nome
    lojas = sorted(
        [{"store_id": sid, "store_name": STORE_NAME_MAP.get(sid, f"Loja {sid}")}
         for sid in set(CNPJ_STORE_MAP.values())],
        key=lambda x: x["store_name"],
    )

    # Data padrão = hoje (para pré-preencher o campo mesmo sem filtro aplicado)
    data_display = data_param or hoje_local().strftime("%Y-%m-%d")

    notas = []

    if store_id_param and data_param:
        store_cnpj_map = {sid: cnpj for cnpj, sid in CNPJ_STORE_MAP.items()}
        cnpj_sel = store_cnpj_map.get(store_id_param)
        # microvix.cnpj_emp é varchar(14) com zeros à esquerda; padeia para casar
        cnpj_sel_padded = cnpj_sel.zfill(14) if cnpj_sel else None

        if cnpj_sel_padded:
            pg_conn = None
            try:
                pg_conn = get_pg_conn()
                pg_cur  = pg_conn.cursor()
                pg_cur.execute("""
                    SELECT
                        documento,
                        COUNT(*)                                            AS itens,
                        ROUND(SUM(valor_total)::numeric, 2)                 AS valor,
                        data_lancamento::date                               AS data,
                        MIN(hora_lancamento)                                AS hora,
                        (data_lancamento::date + MIN(hora_lancamento)::time) AS nf_dt,
                        cnpj_emp,
                        serie
                    FROM microvix_movimento
                    WHERE cod_natureza_operacao = '10030'
                      AND cancelado = 'N'
                      AND excluido  = 'N'
                      AND (tipo_transacao <> 'J' OR tipo_transacao IS NULL)
                      AND codigo_cliente = 1
                      AND cnpj_emp = %s
                      AND data_lancamento::date = %s
                    GROUP BY documento, data_lancamento::date, cnpj_emp, serie
                    ORDER BY MIN(hora_lancamento) DESC
                """, (cnpj_sel_padded, data_param))
                for row in pg_cur.fetchall():
                    cnpj_emp = (row[6] or "").strip()
                    notas.append({
                        "documento":         row[0],
                        "itens":             int(row[1]),
                        "valor":             float(row[2]) if row[2] is not None else 0.0,
                        "data":              row[3],
                        "hora":              (row[4] or "").strip(),
                        "nf_dt":             row[5],
                        "cnpj_emp":          cnpj_emp,
                        "serie":             row[7],
                        "store_id":          store_id_param,
                        "nome_loja":         STORE_NAME_MAP.get(store_id_param),
                        "candidatos":        [],
                        "pessoa_confirmada": None,
                    })
                pg_cur.close()
            except Exception as e:
                print(f"[caixa] Erro PostgreSQL: {e}")
            finally:
                if pg_conn:
                    release_pg_conn(pg_conn)

        if notas:
            docs = [n["documento"] for n in notas]
            dts  = [n["nf_dt"] for n in notas if n["nf_dt"] is not None]
            try:
                conn = get_faciais_conn()
                try:
                    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

                    cursor.execute("""
                        SELECT
                            pp.bill,
                            pp.serie,
                            pp.store_id,
                            p.person_id   AS id_unico,
                            p.full_name   AS nome,
                            p.nickname    AS apelido,
                            p.gender_id   AS genero,
                            p.age         AS idade,
                            r.image_path
                        FROM person_purchases pp
                        JOIN people p ON p.person_id = pp.person_id
                        LEFT JOIN LATERAL (
                            SELECT image_path
                            FROM detection_records
                            WHERE person_id = pp.person_id
                              AND image_path IS NOT NULL
                            ORDER BY created_at DESC
                            LIMIT 1
                        ) r ON TRUE
                        WHERE pp.store_id = %s
                          AND pp.bill = ANY(%s)
                          AND pp.person_id IS NOT NULL
                    """, (store_id_param, docs))
                    # Chave (bill, serie): documento sozinho não identifica a NF (mesmo número se
                    # repete entre séries da mesma loja) — ver "Constraint importante" no CLAUDE.md.
                    confirmados = {(row["bill"], row["serie"]): dict(row) for row in cursor.fetchall()}
                    for v in confirmados.values():
                        v["foto"] = HEIMDALL_IMAGE_BASE + v["image_path"] if v["image_path"] else None

                    # Candidatos: câmeras da loja selecionada, janela cobrindo todo o dia
                    if dts:
                        dt_min = min(dts) - timedelta(minutes=10)
                        dt_max = max(dts) + timedelta(minutes=10)
                        cursor.execute("""
                            SELECT
                                r.detection_record_id   AS id,
                                r.person_id             AS id_unico,
                                r.camera_id,
                                r.image_path,
                                r.created_at,
                                p.full_name             AS nome,
                                p.nickname              AS apelido,
                                p.gender_id             AS genero,
                                p.age                   AS idade
                            FROM detection_records r
                            JOIN people  p ON p.person_id = r.person_id
                            JOIN cameras c ON c.camera_id = r.camera_id
                            WHERE p.person_type_id = 'C'
                              AND c.store_id       = %s
                              AND r.created_at BETWEEN %s AND %s
                            ORDER BY r.created_at DESC
                        """, (store_id_param, dt_min, dt_max))
                        registros = [dict(r) for r in cursor.fetchall()]
                        for reg in registros:
                            reg["foto"] = HEIMDALL_IMAGE_BASE + reg["image_path"] if reg["image_path"] else None

                        for nota in notas:
                            nota["pessoa_confirmada"] = confirmados.get((nota["documento"], nota["serie"]))
                            if nota["nf_dt"] is None:
                                continue
                            janela_ini = nota["nf_dt"] - timedelta(minutes=10)
                            janela_fim = nota["nf_dt"] + timedelta(minutes=10)
                            seen = set()
                            for reg in registros:
                                if janela_ini <= reg["created_at"] <= janela_fim:
                                    if reg["id_unico"] not in seen:
                                        seen.add(reg["id_unico"])
                                        nota["candidatos"].append(reg)
                    else:
                        for nota in notas:
                            nota["pessoa_confirmada"] = confirmados.get((nota["documento"], nota["serie"]))

                    cursor.close()
                    conn.rollback()
                finally:
                    release_faciais_conn(conn)
            except Exception as e:
                print(f"[caixa] Erro faciais: {e}")

    tmpl = "m_caixa.html" if "/m/" in request.path else "tracks_caixa.html"
    return render_template(tmpl, notas=notas, lojas=lojas,
                           store_id_sel=store_id_param, data_sel=data_display,
                           filtro_aplicado=bool(store_id_param and data_param))


@tracks_bp.route("/tracks/caixa/nf/<documento>/pessoa", methods=["POST"])
@tracks_bp.route("/m/tracks/caixa/nf/<documento>/pessoa", methods=["POST"])
def tracks_caixa_set_pessoa(documento):
    """Grava ou altera o comprador confirmado de uma nota fiscal.
    Valida que o cliente foi detectado por câmera da loja que emitiu a NF.
    """
    data = request.get_json() or {}
    try:
        person_id = int(data["person_id"])
    except (KeyError, ValueError, TypeError):
        return jsonify({"error": "person_id inválido"}), 400
    force    = bool(data.get("force"))
    # cnpj_emp e serie enviados pelo front — essenciais para filtrar a NF correta, pois documento
    # sozinho (nem com cnpj_emp) não é único no Microvix: cada série tem numeração sequencial
    # própria, e séries diferentes da mesma loja podem reaproveitar o mesmo número (é essa a causa
    # raiz do reaproveitamento — não a data). Sem a série, um documento ambíguo pode confirmar a
    # pessoa contra uma NF errada (ver seção "Tela Clientes" no CLAUDE.md, onde o mesmo problema
    # foi encontrado e medido).
    cnpj_emp_body = (data.get("cnpj_emp") or "").strip()
    serie_body    = (data.get("serie") or "").strip()

    # 1. Busca a NF para obter cnpj_emp confirmado e horário
    pg_conn = None
    try:
        pg_conn = get_pg_conn()
        pg_cur = pg_conn.cursor()
        conditions = [
            "documento = %s",
            "cod_natureza_operacao = '10030'",
            "cancelado = 'N'",
            "excluido = 'N'",
            "(tipo_transacao <> 'J' OR tipo_transacao IS NULL)",
            "codigo_cliente = 1",
        ]
        params = [documento]
        if cnpj_emp_body:
            conditions.append("cnpj_emp = %s")
            params.append(cnpj_emp_body)
        if serie_body:
            conditions.append("serie = %s")
            params.append(serie_body)
        where = " AND ".join(conditions)
        # ORDER BY hora_lancamento ASC: uma NF pode ter vários itens lançados em minutos
        # diferentes (ex.: NF #18835, 5 itens entre 13:43 e 13:48) — pega o horário do primeiro
        # item, consistente com o MIN(hora_lancamento) usado na listagem (tracks_caixa).
        pg_cur.execute(f"""
            SELECT
                cnpj_emp,
                (data_lancamento::date + hora_lancamento::time) AS nf_dt,
                serie
            FROM microvix_movimento
            WHERE {where}
            ORDER BY hora_lancamento ASC
            LIMIT 1
        """, params)
        nf_row = pg_cur.fetchone()
        pg_cur.close()
    except Exception as e:
        print(f"[caixa/set_pessoa] Erro ao buscar NF: {e}")
        return jsonify({"error": "Erro ao consultar nota fiscal"}), 500
    finally:
        if pg_conn:
            release_pg_conn(pg_conn)

    if not nf_row:
        return jsonify({"error": "Nota fiscal não encontrada"}), 404

    cnpj_emp = (nf_row[0] or "").strip()
    nf_dt    = nf_row[1]
    nf_serie = nf_row[2]
    store_id = CNPJ_STORE_MAP.get(_cnpj_key(cnpj_emp))

    # 2. Valida detecção da pessoa nas câmeras da loja via JOIN no banco
    if not force and store_id is not None and nf_dt is not None:
        janela_ini = nf_dt - timedelta(minutes=10)
        janela_fim = nf_dt + timedelta(minutes=10)
        try:
            conn_v = get_faciais_conn()
            try:
                cur_v = conn_v.cursor()
                cur_v.execute("""
                    SELECT 1
                    FROM detection_records dr
                    JOIN cameras c ON c.camera_id = dr.camera_id
                    WHERE dr.person_id = %s
                      AND c.store_id   = %s
                      AND dr.created_at BETWEEN %s AND %s
                    LIMIT 1
                """, (person_id, store_id, janela_ini, janela_fim))
                encontrado = cur_v.fetchone() is not None
                cur_v.close()
                conn_v.rollback()
            finally:
                release_faciais_conn(conn_v)
        except Exception as e:
            print(f"[caixa/set_pessoa] Erro ao validar detecção: {e}")
            return jsonify({"error": "Erro ao validar detecção da pessoa"}), 500

        if not encontrado:
            nome_loja = STORE_NAME_MAP.get(store_id, f"loja {store_id}")
            return jsonify({
                "error": (
                    f"Pessoa não detectada pelas câmeras de {nome_loja} no período da nota fiscal (±10 min) — "
                    f"person_id={person_id}, store_id={store_id}, cnpj_emp={cnpj_emp}, "
                    f"janela={janela_ini.strftime('%H:%M')}-{janela_fim.strftime('%H:%M')}"
                ),
                "pode_forcar": True,
            }), 422

    try:
        conn = get_faciais_conn()
        try:
            cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cur.execute("""
                INSERT INTO person_purchases (store_id, bill, serie, person_id)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (store_id, bill, serie) DO UPDATE SET person_id = EXCLUDED.person_id
            """, (store_id or 1, documento, nf_serie, person_id))
            cur.execute("""
                SELECT
                    p.person_id   AS id_unico,
                    p.full_name   AS nome,
                    p.nickname    AS apelido,
                    p.gender_id   AS genero,
                    p.age         AS idade,
                    r.image_path
                FROM people p
                LEFT JOIN LATERAL (
                    SELECT image_path FROM detection_records
                    WHERE person_id = p.person_id AND image_path IS NOT NULL
                    ORDER BY created_at DESC LIMIT 1
                ) r ON TRUE
                WHERE p.person_id = %s
            """, (person_id,))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "Pessoa não encontrada"}), 404
            result = dict(row)
            result["foto"] = HEIMDALL_IMAGE_BASE + result["image_path"] if result["image_path"] else None
            conn.commit()
            cur.close()
            return jsonify(result)
        except Exception:
            conn.rollback()
            raise
        finally:
            release_faciais_conn(conn)
    except Exception as e:
        print(f"[caixa/set_pessoa] Erro: {e}")
        return jsonify({"error": str(e)}), 500


@tracks_bp.route("/tracks/caixa/nf/<documento>/pessoa", methods=["DELETE"])
@tracks_bp.route("/m/tracks/caixa/nf/<documento>/pessoa", methods=["DELETE"])
def tracks_caixa_del_pessoa(documento):
    """Remove o comprador confirmado de uma nota fiscal."""
    # cnpj_emp enviado pelo front (nf.cnpj_emp, já conhecido pela tela) — evita resolver o
    # store_id por uma busca "documento sozinho" em microvix_movimento, que pode achar a loja
    # errada quando o mesmo número de documento existe em CNPJs distintos.
    # serie também enviada pelo front (nf.serie) — mesmo motivo: documento se repete entre séries
    # da mesma loja (ver "Constraint importante" no CLAUDE.md).
    cnpj_emp_param = (request.args.get("cnpj_emp") or "").strip()
    serie_param    = (request.args.get("serie") or "").strip()
    store_id = None
    if cnpj_emp_param:
        store_id = CNPJ_STORE_MAP.get(_cnpj_key(cnpj_emp_param))
    else:
        pg_conn = None
        try:
            pg_conn = get_pg_conn()
            pg_cur = pg_conn.cursor()
            pg_cur.execute(
                "SELECT cnpj_emp FROM microvix_movimento WHERE documento = %s LIMIT 1",
                (documento,)
            )
            row = pg_cur.fetchone()
            pg_cur.close()
            if row:
                store_id = CNPJ_STORE_MAP.get(_cnpj_key(row[0] or ""))
        except Exception as e:
            print(f"[caixa/del_pessoa] Erro ao buscar store_id: {e}")
        finally:
            if pg_conn:
                release_pg_conn(pg_conn)

    try:
        conn = get_faciais_conn()
        try:
            cur = conn.cursor()
            if store_id is not None and serie_param:
                cur.execute("""
                    UPDATE person_purchases SET person_id = NULL
                    WHERE store_id = %s AND bill = %s AND serie = %s
                """, (store_id, documento, serie_param))
            elif store_id is not None:
                # Fallback: sem serie no request (chamada antiga), filtra só por store_id+bill
                cur.execute("""
                    UPDATE person_purchases SET person_id = NULL
                    WHERE store_id = %s AND bill = %s
                """, (store_id, documento))
            else:
                # Fallback: remove sem filtrar store_id
                cur.execute("""
                    UPDATE person_purchases SET person_id = NULL
                    WHERE bill = %s
                """, (documento,))
            conn.commit()
            cur.close()
            return jsonify({"ok": True})
        except Exception:
            conn.rollback()
            raise
        finally:
            release_faciais_conn(conn)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@tracks_bp.route("/tracks/caixa/pessoa/<int:person_id>")
def tracks_caixa_get_pessoa(person_id):
    """Busca detalhes de uma pessoa (tipo Cliente) pelo ID."""
    try:
        conn = get_faciais_conn()
        try:
            cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cur.execute("""
                SELECT
                    p.person_id   AS id_unico,
                    p.full_name   AS nome,
                    p.nickname    AS apelido,
                    p.gender_id   AS genero,
                    p.age         AS idade,
                    r.image_path
                FROM people p
                LEFT JOIN LATERAL (
                    SELECT image_path FROM detection_records
                    WHERE person_id = p.person_id AND image_path IS NOT NULL
                    ORDER BY created_at DESC LIMIT 1
                ) r ON TRUE
                WHERE p.person_id = %s
                  AND p.person_type_id = 'C'
            """, (person_id,))
            row = cur.fetchone()
            cur.close()
            conn.rollback()
            if not row:
                return jsonify({"error": "Pessoa não encontrada"}), 404
            result = dict(row)
            result["foto"] = HEIMDALL_IMAGE_BASE + result["image_path"] if result["image_path"] else None
            return jsonify(result)
        finally:
            release_faciais_conn(conn)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@tracks_bp.route("/tracks/api/empresas")
def tracks_api_empresas():
    """Retorna lista de empresas com a cor de fundo de cada tema."""
    try:
        conn = get_faciais_conn()
        try:
            cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cur.execute("""
                SELECT
                    c.company_id,
                    c.company_name,
                    COALESCE(t.background_color, '#0f1117') AS background_color
                FROM companies c
                LEFT JOIN company_themes t ON t.company_id = c.company_id
                ORDER BY c.company_name
            """)
            rows = [dict(r) for r in cur.fetchall()]
            cur.close()
            conn.rollback()
            return jsonify(rows)
        finally:
            release_faciais_conn(conn)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@tracks_bp.route("/tracks/caixa/nf/<documento>")
def tracks_caixa_nf_itens(documento):
    """Itens de uma NF. `cnpj_emp` e `serie` são essenciais para identificar a NF certa —
    documento sozinho não é único: se reaproveita entre lojas distintas (cnpj_emp diferente)
    e entre séries diferentes na mesma loja, cada uma com sua própria numeração sequencial
    (é essa a causa raiz do reaproveitamento — não a data). Sem esses dois filtros a query
    pode trazer itens de uma NF completamente diferente que só coincide no número do
    documento (ver seção "Tela Clientes" no CLAUDE.md).
    """
    cnpj_emp   = (request.args.get("cnpj_emp") or "").strip()
    serie_param = (request.args.get("serie") or "").strip()
    pg_conn = None
    try:
        pg_conn = get_pg_conn()
        pg_cur = pg_conn.cursor()
        conditions = [
            "m.documento = %s",
            "m.cod_natureza_operacao = '10030'",
            "m.cancelado = 'N'",
            "m.excluido = 'N'",
            "(m.tipo_transacao <> 'J' OR m.tipo_transacao IS NULL)",
            "m.codigo_cliente = 1",
        ]
        params = [documento]
        if cnpj_emp:
            conditions.append("m.cnpj_emp = %s")
            params.append(cnpj_emp)
        if serie_param:
            conditions.append("m.serie = %s")
            params.append(serie_param)
        where = " AND ".join(conditions)
        pg_cur.execute(f"""
            SELECT
                m.cod_produto,
                p.nome AS produto_nome,
                m.quantidade,
                m.valor_liquido
            FROM microvix_movimento m
            LEFT JOIN microvix_produtos p ON m.cod_produto = p.cod_produto AND m.portal = p.portal
            WHERE {where}
            ORDER BY m.cod_produto
        """, params)
        rows = pg_cur.fetchall()
        pg_cur.close()
    except Exception as e:
        print(f"[caixa/nf] Erro PostgreSQL: {e}")
        return jsonify({"error": str(e)}), 500
    finally:
        if pg_conn:
            release_pg_conn(pg_conn)

    itens = [
        {
            "cod_produto":    row[0],
            "produto_nome":   row[1] or "—",
            "quantidade":     float(row[2]) if row[2] is not None else 0,
            "valor_unitario": float(row[3]) if row[3] is not None else 0.0,
        }
        for row in rows
    ]
    return jsonify(itens)


@tracks_bp.route("/tracks/carga")
def tracks_carga():
    cargas = []
    pg_conn = None
    try:
        pg_conn = get_pg_conn()
        pg_cur = pg_conn.cursor()
        pg_cur.execute("""
            SELECT
                id_carga,
                microvix_grupo_lojas,
                microvix_lojas,
                microvix_clientes_fornecedores,
                microvix_movimento,
                microvix_produtos,
                microvix_produtos_detalhes,
                created_at
            FROM microvix_carga
            ORDER BY created_at DESC
            LIMIT 20
        """)
        for row in pg_cur.fetchall():
            cargas.append({
                "id_carga":                      row[0],
                "microvix_grupo_lojas":           row[1],
                "microvix_lojas":                 row[2],
                "microvix_clientes_fornecedores": row[3],
                "microvix_movimento":             row[4],
                "microvix_produtos":              row[5],
                "microvix_produtos_detalhes":     row[6],
                "created_at":                     row[7],
            })
        pg_cur.close()
    except Exception as e:
        print(f"[carga] Erro PostgreSQL: {e}")
    finally:
        if pg_conn:
            release_pg_conn(pg_conn)
    return render_template("tracks_carga.html", cargas=cargas)


@tracks_bp.route("/tracks/carga/sync", methods=["POST"])
def tracks_carga_sync():
    import threading as _threading
    from microvix_ingest import run_incremental, get_status
    st = get_status()
    if st["running"]:
        return jsonify({"ok": False, "error": "Sincronização já em andamento."})
    t = _threading.Thread(target=run_incremental, daemon=True)
    t.start()
    return jsonify({"ok": True})


@tracks_bp.route("/tracks/carga/full-load", methods=["POST"])
def tracks_carga_full_load():
    import threading as _threading
    from microvix_ingest import run_full_load, get_status
    from config import MICROVIX_PORTAIS
    data = request.get_json(silent=True) or {}
    cnpj = data.get("cnpj", "").strip()
    data_inicio = data.get("data_inicio", "").strip()
    if not cnpj or not data_inicio:
        return jsonify({"ok": False, "error": "Informe cnpj e data_inicio (YYYY-MM-DD)."}), 400
    if not any(p["cnpj"] == cnpj for p in MICROVIX_PORTAIS):
        return jsonify({"ok": False, "error": f"CNPJ {cnpj} não está em MICROVIX_PORTAIS."}), 400
    st = get_status()
    if st["running"]:
        return jsonify({"ok": False, "error": "Sincronização já em andamento."})
    t = _threading.Thread(target=run_full_load, args=(cnpj, data_inicio), daemon=True)
    t.start()
    return jsonify({"ok": True, "cnpj": cnpj, "data_inicio": data_inicio})


@tracks_bp.route("/tracks/carga/status")
def tracks_carga_status():
    from microvix_ingest import get_status
    return jsonify(get_status())


@tracks_bp.route("/tracks/logs")
def tracks_logs():
    error = None
    logs = []
    try:
        resp = requests.get(
            f"{ZIONS_API_URL}/facial_recognition_log",
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {ZIONS_TOKEN}",
                "paginate": "10",
                "orderDirection": "desc",
            },
            timeout=10,
        )
        if resp.ok:
            body = resp.json()
            logs = body.get("data", [])
        else:
            error = f"HTTP {resp.status_code}: {resp.text[:300]}"
    except Exception as e:
        error = str(e)
    return render_template("tracks_logs.html", logs=logs, error=error)
