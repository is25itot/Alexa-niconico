import datetime
import hashlib
import json
import logging
import os
import random
import re
import time
import unicodedata
import urllib.parse
import urllib.request
import uuid
from xml.sax.saxutils import escape as xml_escape

import boto3
from ask_sdk_core.dispatch_components import (
    AbstractExceptionHandler, AbstractRequestHandler, AbstractRequestInterceptor)
from ask_sdk_core.skill_builder import SkillBuilder
from ask_sdk_core.utils import is_intent_name, is_request_type
from ask_sdk_model import Intent, Slot
from ask_sdk_model.dialog import ElicitSlotDirective
from ask_sdk_model.interfaces.audioplayer import (
    AudioItem, AudioItemMetadata, PlayBehavior, PlayDirective, StopDirective, Stream)
from ask_sdk_model.interfaces.display import Image, ImageInstance


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------
# 曲リスト(普段は S3 の Media/songs.json を読む。読めないときは DEFAULT_LIBRARY を使う)
# idは英数字・_・- のみ("." は使わない)
# ---------------------------------------------------------------
DEFAULT_LIBRARY = [
    {"id": "test1", "key": "Media/test1.mp3", "title": "テスト1", "aliases": ["テストいち", "テスト一"]},
    {"id": "test2", "key": "Media/test2.mp3", "title": "テスト2", "aliases": ["テストに", "テスト二"]},
    {"id": "test3", "key": "Media/test3.mp3", "title": "テスト3", "aliases": ["テストさん", "テスト三"]},
    {"id": "test4", "key": "Media/test4.mp3", "title": "テスト4", "aliases": ["テストよん", "テスト四"]},
    {"id": "test5", "key": "Media/test5.mp3", "title": "テスト5", "aliases": ["テストご", "テスト五"]},
    {"id": "test6", "key": "Media/test6.mp3", "title": "テスト6", "aliases": ["テストろく", "テスト六"]},
    {"id": "test7", "key": "Media/test7.mp3", "title": "テスト7", "aliases": ["テストなな", "テスト七"]},
]
LIBRARY_KEY = "Media/songs.json"
LIBRARY_TTL = 60          # 秒。JSONを更新してから反映されるまでの目安
LIBRARY = []
SONGS = {}
SONG_IDS = []
_library_loaded_at = 0


def _set_library(library):
    global LIBRARY, SONGS, SONG_IDS
    LIBRARY = [dict(s, source=s.get("source", "s3")) for s in library]
    SONGS = {s["id"]: s for s in LIBRARY}
    SONG_IDS = [s["id"] for s in library]


_set_library(list(DEFAULT_LIBRARY))

# ---------------------------------------------------------------
# S3(署名付きURLと、再生設定の保存)
# ---------------------------------------------------------------
BUCKET = os.environ.get("S3_PERSISTENCE_BUCKET")
s3_client = boto3.client(
    "s3",
    region_name=os.environ.get("S3_PERSISTENCE_REGION"),
    config=boto3.session.Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        connect_timeout=2,
        read_timeout=3,
        retries={"max_attempts": 1}))


# 検索で見つけた曲(再生キューと一緒に State/...json に保存される)。load_state が入れ替える
QUEUE_SONGS = {}

def get_song(song_id):
    return SONGS.get(song_id) or QUEUE_SONGS.get(song_id)


# ---------------------------------------------------------------
# 音声サーバー
#   {"base_url": "https://<ドメイン>.duckdns.org", "api_key": "..."}
# ---------------------------------------------------------------
SERVER_CONFIG_KEY = "Config/server.json"
SERVER_CONFIG_TTL = 300
VIDEO_ID_RE = re.compile(r"(sm|nm|so)?\d{1,12}")
PLAY_WAIT_SEC = 3       # 再生開始のとき、サーバーの準備を待つ秒数(Alexaの応答は約8秒まで)
ENQUEUE_WAIT_SEC = 2    # 次の曲の予約のとき
SEARCH_LIMIT = 10           # サーバー検索で、キューに入れる曲数
SEARCH_TIMEOUT = 4          # 検索APIを待つ秒数
SEARCH_PLAY_WAIT_SEC = 2    # 検索のあと、最初の曲の準備を待つ秒数

# エンドレス再生(検索したキーワードの曲を、キューの残りが少なくなるたびに足していく)
RADIO_PAGE_SIZE = SEARCH_LIMIT        # 1回に足す曲数(= SEARCH_LIMIT)
RADIO_POOL_PAGES = 20       # 再生数の多い上位 10曲 x 20ページ = 200曲 から選ぶ
REFILL_THRESHOLD = 3        # 現在の曲のあとに残る曲が、これ以下になったら足す
REFILL_TIMEOUT = 3          # 足すときの検索を待つ秒数
MAX_QUEUE = 40              # キューがこれを超えたら、再生済みの古い曲を捨てる
KEEP_HISTORY = 10           # 捨てるとき、「前の曲」用に残す曲数
RECENT_LIMIT = 100          # 直近に出した曲(重複を避ける)の記憶数

# 取得待ちのとき、短い無音を流して、終わりかけに自動で再確認する
WAIT_AUDIO_KEY = "Media/wait.mp3"
WAIT_PREFIX = "wait|"
WAIT_MAX_RETRY = 10         # 待機音声を続ける回数(6秒 x 10回 = 約1分)
WAIT_CHECK_SEC = 3          # 再確認のとき、サーバーの準備を待つ秒数

# ランキング(サーバー検索の期間・タグ指定で作る自作ランキング)
RANKING_GENRES = {"総合": None, "ボーカロイド": "VOCALOID"}   # ジャンル名 -> タグ
RANKING_TERMS = {"日間": 1, "週間": 7, "月間": 30}            # 期間名 -> 日数

_server_cfg = None
_server_cfg_loaded_at = 0


class StreamNotReady(Exception):
    """再生用のURLを用意できなかった。status: processing / error / unreachable"""
    def __init__(self, status):
        super().__init__(status)
        self.status = status


def get_server_config():
    global _server_cfg, _server_cfg_loaded_at
    now = time.time()
    if _server_cfg and now - _server_cfg_loaded_at < SERVER_CONFIG_TTL:
        return _server_cfg
    try:
        obj = s3_client.get_object(Bucket=BUCKET, Key=SERVER_CONFIG_KEY)
        cfg = json.loads(obj["Body"].read().decode("utf-8"))
        if cfg.get("base_url") and cfg.get("api_key"):
            _server_cfg, _server_cfg_loaded_at = cfg, now
    except Exception as e:
        logger.error("サーバー設定を読めませんでした: %s", e)
    return _server_cfg


def server_get(path, timeout):
    cfg = get_server_config()
    if not cfg:
        raise RuntimeError("server config missing")
    req = urllib.request.Request(
        cfg["base_url"].rstrip("/") + path,
        headers={"X-API-Key": cfg["api_key"]})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def get_server_audio_url(video_id, wait_sec):
    """再生用の署名付きURLを返す。用意できなければ StreamNotReady。
    prepare は最初に1回だけ呼び、あとは status で確認する(失敗した取得をやり直さないため)"""
    deadline = time.time() + wait_sec

    def timeout():
        return max(0.5, min(3, deadline - time.time()))

    try:
        res = server_get("/api/prepare/" + video_id, timeout())
        while res.get("status") == "processing" and time.time() < deadline:
            time.sleep(1)
            res = server_get("/api/status/" + video_id, timeout())
    except Exception as e:
        logger.error("サーバーに接続できません: %s", e)
        raise StreamNotReady("unreachable")
    status = res.get("status")
    if status == "ready" and res.get("url"):
        return res["url"]
    if status == "error":
        logger.error("サーバーの取得が失敗: %s %s", video_id, res.get("detail"))
        raise StreamNotReady("error")
    raise StreamNotReady("processing")   # processing / none


def prefetch_server_song(video_id):
    """次の曲を先に用意させる(結果は待たない)"""
    try:
        server_get("/api/prepare/" + video_id, 1.5)
    except Exception as e:
        logger.info("先読みに失敗: %s", e)


def get_stream_url(song_id, wait_sec):
    song = get_song(song_id)
    if song["source"] == "server":
        return get_server_audio_url(song["video_id"], wait_sec)
    return create_long_presigned_url(song["key"])


def _clean_library(raw):
    """JSONの中身を確認して、使える曲だけを返す"""
    if isinstance(raw, dict):
        raw = raw.get("songs", [])
    library, seen = [], set()
    for item in raw:
        try:
            song_id, title = str(item["id"]), item["title"]
        except (KeyError, TypeError):
            logger.warning("曲リストの項目を読み飛ばしました: %r", item)
            continue
        if not re.fullmatch(r"[A-Za-z0-9_-]+", song_id) or song_id in seen:
            logger.warning("idが不正か重複しています: %r", song_id)
            continue
        key = item.get("key")
        video_id = item.get("video_id")
        # video_id があればサーバー。source で "s3" と書けば、S3の曲として扱える
        source = item.get("source") or ("server" if video_id else "s3")
        if source == "server":
            if not (isinstance(video_id, str) and VIDEO_ID_RE.fullmatch(video_id)):
                logger.warning("video_idが不正です: %r", item)
                continue
        elif not key:
            logger.warning("keyがありません: %r", item)
            continue
        seen.add(song_id)
        library.append({
            "id": song_id, "key": key, "title": title,
            "source": source, "video_id": video_id,
            "aliases": list(item.get("aliases", [])),
            "tags": list(item.get("tags", [])),
            "subtitle": item.get("subtitle", ""),
            "art": item.get("art")})
    return library


def refresh_library():
    """S3の曲リストを読み込む(失敗したら、今のリストのまま使い続ける)"""
    global _library_loaded_at
    now = time.time()
    if now - _library_loaded_at < LIBRARY_TTL:
        return
    _library_loaded_at = now  # 失敗しても、毎回やり直さない
    try:
        obj = s3_client.get_object(Bucket=BUCKET, Key=LIBRARY_KEY)
        library = _clean_library(json.loads(obj["Body"].read().decode("utf-8")))
        if library:
            _set_library(library)
        else:
            logger.warning("曲リストが空だったので、今のリストを使います")
    except Exception as e:
        logger.info("曲リストをS3から読めませんでした。今のリストを使います: %s", e)


def create_long_presigned_url(object_name, expires=3600):
    return s3_client.generate_presigned_url(
        "get_object",
        Params={"Bucket": BUCKET, "Key": object_name},
        ExpiresIn=expires)


def state_key(handler_input):
    user_id = handler_input.request_envelope.context.system.user.user_id
    return "State/{}.json".format(hashlib.sha256(user_id.encode()).hexdigest()[:32])


def make_order(shuffle, first=None, ids=None):
    """再生順(曲idのリスト)を作る。ids を省略すると、曲リスト全曲。
    シャッフル時は first を先頭にできる"""
    order = list(SONG_IDS if ids is None else ids)
    if shuffle:
        random.shuffle(order)
        if first in order:
            order.remove(first)
            order.insert(0, first)
    return order


def load_state(handler_input):
    global QUEUE_SONGS
    try:
        obj = s3_client.get_object(Bucket=BUCKET, Key=state_key(handler_input))
        state = json.loads(obj["Body"].read())
    except Exception as e:
        logger.info("状態を読み込めませんでした(初回の可能性): %s", e)
        state = {}
    state.setdefault("shuffle", False)
    state.setdefault("loop", "off")  # off / all / one
    state.setdefault("songs", {})     # 検索で見つけた曲の情報 {id: {...}}
    state.setdefault("radio", None)   # エンドレス再生の情報(キーワードなど)
    # 曲リストを変更した場合などは、再生順を作り直す
    order = state.get("order", [])
    if state["songs"]:
        ok = bool(order) and set(order) <= set(SONG_IDS) | set(state["songs"])
    else:
        ok = sorted(order) == sorted(SONG_IDS)
    if not ok:
        reset_to_library(state)
    QUEUE_SONGS = state["songs"]
    return state


def reset_to_library(state):
    """再生キューを、曲リストの全曲に戻す"""
    state["songs"], state["base"], state["radio"] = {}, None, None
    state["order"] = make_order(state["shuffle"])


def queue_base(state):
    """シャッフルをオフにしたときの並び(検索のキューなら、見つかった順)"""
    return state.get("base") or list(SONG_IDS)


def save_state(handler_input, state):
    try:
        s3_client.put_object(
            Bucket=BUCKET, Key=state_key(handler_input),
            Body=json.dumps(state).encode("utf-8"))
    except Exception as e:
        logger.error("状態を保存できませんでした: %s", e)


# ---------------------------------------------------------------
# 曲の選び方
# ---------------------------------------------------------------
def next_song(state, current, manual):
    """次に再生する曲のidを返す。再生を終えるべきときは None。
    manual=True は「次の曲」と言われた場合(最後の曲でも先頭へ戻る)"""
    if state["loop"] == "one" and not manual and get_song(current):
        return current
    order = state["order"]
    pos = order.index(current) if current in order else -1
    if pos + 1 < len(order):
        return order[pos + 1]
    # 最後の曲まで来た
    if state["loop"] == "off" and not manual:
        return None
    if state["shuffle"]:  # 一周したら並べ直す(直前の曲が先頭に来ないようにする)
        new_order = make_order(True, ids=order)
        if len(new_order) > 1 and new_order[0] == current:
            new_order[0], new_order[1] = new_order[1], new_order[0]
        state["order"] = new_order
    return state["order"][0]


def prev_song(state, current):
    order = state["order"]
    pos = order.index(current) if current in order else 0
    return order[(pos - 1) % len(order)]


# ---------------------------------------------------------------
# トークンと再生指示
# ---------------------------------------------------------------
def make_token(song_id):
    # 同じ曲を続けて流しても区別できるよう、ランダムな文字列を付ける
    return "{}.{}".format(song_id, uuid.uuid4().hex[:8])


def parse_song_id(token):
    if not token:
        return None
    song_id = token.split(".")[0]
    if song_id.startswith(WAIT_PREFIX):   # 待機音声 → 本来流したい曲のid
        song_id = song_id.split("|")[1]
    return song_id if get_song(song_id) else None


def parse_wait_token(token):
    """待機音声のトークンから (曲id, 何回目か) を取り出す。待機音声でなければ None"""
    head = (token or "").split(".")[0]
    if not head.startswith(WAIT_PREFIX):
        return None
    try:
        _, song_id, retry = head.split("|")
        return song_id, int(retry)
    except ValueError:
        return None


def current_song_id(handler_input):
    audio = handler_input.request_envelope.context.audio_player
    return parse_song_id(audio.token) if audio and audio.token else None


def build_metadata(song_id):
    song = get_song(song_id)
    image = None
    art_url = song.get("art_url") or (
        create_long_presigned_url(song["art"]) if song.get("art") else None)
    if art_url:
        image = Image(
            content_description=song["title"],
            sources=[ImageInstance(url=art_url)])
    return AudioItemMetadata(
        title=song["title"],
        subtitle=song.get("subtitle") or None,
        art=image,
        background_image=image)


def build_play_directive(song_id, behavior, previous_token=None, offset=0, wait_sec=PLAY_WAIT_SEC):
    """再生指示を作る。サーバーの曲が用意できなければ StreamNotReady"""
    url = get_stream_url(song_id, wait_sec)
    return PlayDirective(
        play_behavior=behavior,
        audio_item=AudioItem(
            stream=Stream(
                token=make_token(song_id),
                url=url,
                offset_in_milliseconds=offset,
                expected_previous_token=previous_token),
            metadata=build_metadata(song_id)))


def build_wait_directive(song_id, retry, behavior, previous_token=None):
    """取得待ちのあいだ流す短い無音の再生指示"""
    return PlayDirective(
        play_behavior=behavior,
        audio_item=AudioItem(
            stream=Stream(
                token="{}{}|{}.{}".format(WAIT_PREFIX, song_id, retry, uuid.uuid4().hex[:8]),
                url=create_long_presigned_url(WAIT_AUDIO_KEY),
                offset_in_milliseconds=0,
                expected_previous_token=previous_token),
            metadata=AudioItemMetadata(
                title="準備中…", subtitle=get_song(song_id)["title"])))


NOT_READY_SPEECH = {
    "error": "{}は取得できませんでした。",
    "unreachable": "サーバーに接続できません。",
}


def prefetch_next(handler_input, song_id):
    """再生順で次の曲がサーバーの曲なら、先に用意させる(1曲だけ)"""
    if not (QUEUE_SONGS or any(s["source"] == "server" for s in LIBRARY)):
        return
    try:
        order = load_state(handler_input)["order"]
        if song_id not in order:
            return
        nxt = get_song(order[(order.index(song_id) + 1) % len(order)])
        if nxt and nxt["id"] != song_id and nxt["source"] == "server":
            prefetch_server_song(nxt["video_id"])
    except Exception as e:
        logger.info("先読みをスキップ: %s", e)


def speech_title(title):
    """曲名を読み上げ用に整える(【】[]の中身を除き、長いときは切り、SSML用に変換する)"""
    t = re.sub(r"【[^】]*】|\[[^\]]*\]", "", title or "").strip() or (title or "")
    return xml_escape(t[:25])


def play_track(handler_input, speech, song_id, offset=0,wait_sec=PLAY_WAIT_SEC, prefetch=True):
    builder = handler_input.response_builder
    skipped = 0
    while True:
        try:
            directive = build_play_directive(
                song_id, PlayBehavior.REPLACE_ALL, offset=offset, wait_sec=wait_sec)
            break
        except StreamNotReady as e:
            # 取得に失敗した曲(ログインが必要な動画など)は飛ばして、次の曲を試す(2曲まで)
            if e.status == "error" and skipped < 2:
                nxt = next_song(load_state(handler_input), song_id, True)
                if nxt and nxt != song_id:
                    skipped += 1
                    speech = "取得できない曲があったので、{}を再生します。".format(
                        speech_title(get_song(nxt)["title"]))
                    song_id, offset = nxt, 0
                    continue
            if e.status == "processing":
                # 準備中: 短い無音を流して、終わりかけに自動で再確認する
                title = speech_title(get_song(song_id)["title"])
                return (builder.speak("{}を準備しています。少々お待ちください。".format(title))
                        .add_directive(build_wait_directive(
                            song_id, 0, PlayBehavior.REPLACE_ALL))
                        .set_should_end_session(True).response)
            # 再生指示は出さない(今流れている曲があれば、そのまま続く)
            msg = NOT_READY_SPEECH.get(e.status, "再生できませんでした。").format(
                speech_title(get_song(song_id)["title"]))
            return builder.speak(msg).set_should_end_session(True).response
    if speech:
        builder.speak(speech)
    if prefetch:
        prefetch_next(handler_input, song_id)
    return builder.add_directive(directive).set_should_end_session(True).response


def normalize(text):
    """スペースを取り除き、全角・半角、かな、漢数字をそろえる"""
    t = "".join(unicodedata.normalize("NFKC", text or "").split()).lower()
    t = t.translate(str.maketrans("〇一二三四五六七八九", "0123456789"))
    return "".join(chr(ord(c) - 0x60) if "ァ" <= c <= "ヶ" else c for c in t)


def clean_query(text):
    """検索語の前後に混ざった「ニコプレーヤーで」「〜を流して」などを取り除く"""
    t = (text or "").strip()
    t = re.sub(r"^ニコプレーヤー(で|に|を|は)?\s*", "", t)
    t = re.sub(r"\s*(を|の曲を|の曲)?\s*(流して|かけて|再生して|聞きたい|聞かせて)(ください)?$", "", t)
    return t.strip()


GENERIC_WORDS = {"音楽", "曲", "何か", "なにか", "ミュージック", "おんがく"}
CANCEL_WORDS = {
    "やめて", "やめる", "キャンセル", "中止", "ちゅうし",
    "いいです", "もういいです", "もういい", "大丈夫", "だいじょうぶ",
    "やっぱりいい", "やっぱりいいです", "やっぱりやめる", "やっぱりやめて",
}


def elicit_query(builder, speech):
    """曲名を聞き返す。次の返事は、曲名だけで受け取れる"""
    return (builder
            .speak(speech)
            .ask("曲名を言ってください。")   # 返事がなかったときの再質問
            .add_directive(ElicitSlotDirective(
                slot_to_elicit="query",
                updated_intent=Intent(
                    name="SearchPlayIntent",
                    slots={"query": Slot(name="query")})))
            .set_should_end_session(False).response)


FAVORITE_RE = re.compile(r"お気に入り(の)?")

def split_favorite(query):
    """「お気に入り」を含む検索語なら (True, 残りの語) を返す"""
    m = FAVORITE_RE.search(query)
    if not m:
        return False, query
    return True, (query[:m.start()] + query[m.end():]).strip()


def search_songs(query):
    q = normalize(query)
    if not q:
        return []
    scored = []
    for song in LIBRARY:
        names = [normalize(n) for n in
                [song["title"]] + song.get("aliases", []) + song.get("tags", [])]
        if q in names:
            score = 3          # 完全一致
        elif any(q in n for n in names):
            score = 2          # キーワードを含む
        elif any(n and n in q for n in names):
            score = 1          # 曲名がキーワードの中に含まれる
        else:
            continue
        scored.append((score, song["id"]))
    scored.sort(key=lambda x: -x[0])
    if not scored:
        return []
    top = scored[0][0]
    return [sid for score, sid in scored if score == top]   # 最高点の曲だけを返す


def format_count(n):
    return "{:.1f}万".format(n / 10000).replace(".0万", "万") if n >= 10000 else str(n)


def make_subtitle(views, duration):
    """Echo Showのサブタイトル(投稿者名は検索APIでは取れないので、再生時間と再生数)"""
    parts = []
    if isinstance(duration, int) and duration > 0:
        parts.append("{}:{:02d}".format(duration // 60, duration % 60))
    if isinstance(views, int):
        parts.append("再生 " + format_count(views))
    return " / ".join(parts)


def slot_canonical(slot):
    """スロットの値を、同義語を正規の値に直して返す。認識できなければ None"""
    try:
        for auth in slot.resolutions.resolutions_per_authority:
            code = getattr(auth.status.code, "value", auth.status.code)
            if code == "ER_SUCCESS_MATCH":
                return auth.values[0].value.name
    except AttributeError:
        pass
    return None


def search_server(query, offset=0, prefetch=None, timeout=SEARCH_TIMEOUT, days=0, exact=False):
    """サーバー(ニコニコ)で検索して、キューに入れる曲の情報を返す。失敗したら例外"""
    params = {"q": query, "limit": SEARCH_LIMIT, "offset": offset}
    if prefetch is not None:
        params["prefetch"] = prefetch
    if days:
        params["days"] = days
    if exact:
        params["exact"] = "true"
    res = server_get("/api/search?" + urllib.parse.urlencode(params), timeout)
    songs = []
    for d in res.get("results", []):
        vid = d.get("id")
        if not (isinstance(vid, str) and VIDEO_ID_RE.fullmatch(vid)):
            continue
        songs.append({
            "id": vid, "video_id": vid, "source": "server",
            "title": d.get("title") or vid,
            "subtitle": d.get("uploader") or make_subtitle(d.get("views"), d.get("duration")),
            "art_url": d.get("thumbnail")})
    return songs


def pick_next_page(radio, shuffle):
    """次に足すページを選ぶ。シャッフル中は未使用のページからランダム、そうでなければ順番どおり"""
    if len(radio["used"]) >= RADIO_POOL_PAGES:   # 一巡したら、最初から
        radio["used"] = []
    candidates = [p for p in range(RADIO_POOL_PAGES) if p not in radio["used"]]
    return random.choice(candidates) if shuffle else candidates[0]


def trim_queue(state, current_id):
    """キューが長くなりすぎたら、再生済みの古い曲を捨てる"""
    order = state["order"]
    if len(order) <= MAX_QUEUE or current_id not in order:
        return
    state["order"] = order[max(0, order.index(current_id) - KEEP_HISTORY):]
    keep = set(state["order"])
    for sid in [k for k in state["songs"] if k not in keep]:
        del state["songs"][sid]
    state["base"] = [i for i in (state.get("base") or []) if i in keep]


def refill_radio(state, current_id):
    """エンドレス再生: キューの残りが少なくなったら、同じキーワードの曲を足す。足したら True"""
    radio = state.get("radio")
    if not radio or state["loop"] == "one" or current_id not in state["order"]:
        return False
    order = state["order"]
    if len(order) - order.index(current_id) - 1 > REFILL_THRESHOLD:
        return False
    page = pick_next_page(radio, state["shuffle"])
    try:
        # 先読みはこちらで行うので、サーバーには頼まない(prefetch=0)
        found = search_server(radio["q"], offset=page * RADIO_PAGE_SIZE, prefetch=0, timeout=REFILL_TIMEOUT, days=radio.get("days", 0), exact=radio.get("exact", False))
    except Exception as e:
        logger.warning("曲を足せませんでした: %s", e)
        return False
    radio["used"].append(page)
    recent = set(radio["recent"])
    new = [s for s in found if s["id"] not in recent and s["id"] not in state["songs"]]
    if not new:
        return False
    if state["shuffle"]:
        random.shuffle(new)
    ids = [s["id"] for s in new]
    for s in new:
        state["songs"][s["id"]] = s
    state["order"] = order + ids
    state["base"] = (state.get("base") or []) + ids
    radio["recent"] = (radio["recent"] + ids)[-RECENT_LIMIT:]
    trim_queue(state, current_id)
    logger.info("曲を足しました: page=%d +%d曲 (キュー %d曲)", page, len(ids), len(state["order"]))
    return True


# ---------------------------------------------------------------
# ハンドラ
# ---------------------------------------------------------------
class StartPlaybackHandler(AbstractRequestHandler):
    """スキル起動時、「音楽をかけて」"""
    def can_handle(self, handler_input):
        return (is_request_type("LaunchRequest")(handler_input)
                or is_intent_name("PlayMusicIntent")(handler_input))

    def handle(self, handler_input):
        state = load_state(handler_input)
        reset_to_library(state)
        save_state(handler_input, state)
        speech = "シャッフルで再生します。" if state["shuffle"] else "再生します。"
        return play_track(handler_input, speech, state["order"][0])


class RankingPlayIntentHandler(AbstractRequestHandler):
    """「ボーカロイドの週間ランキングを流して」→ ランキングの曲をエンドレスで再生する"""
    def can_handle(self, handler_input):
        return is_intent_name("RankingPlayIntent")(handler_input)

    def handle(self, handler_input):
        slots = handler_input.request_envelope.request.intent.slots or {}
        genre = slot_canonical(slots.get("genre")) or "総合"
        term = slot_canonical(slots.get("term")) or "週間"
        tag = RANKING_GENRES.get(genre)
        days = RANKING_TERMS.get(term, 7)
        builder = handler_input.response_builder

        state = load_state(handler_input)
        try:
            found = search_server(tag or "", days=days, exact=bool(tag))
        except Exception as e:
            logger.error("ランキングの取得に失敗: %s", e)
            return (builder.speak("検索サーバーに接続できません。")
                    .set_should_end_session(True).response)
        if not found:
            return (builder.speak("{}の{}ランキングは見つかりませんでした。".format(genre, term))
                    .set_should_end_session(True).response)

        ids = [s["id"] for s in found]
        state["songs"] = {s["id"]: s for s in found}
        state["base"] = ids
        state["order"] = make_order(state["shuffle"], first=ids[0], ids=ids)
        state["radio"] = {"q": tag or "", "days": days, "exact": bool(tag), "used": [0], "recent": ids}   # 以降、同じランキングの曲を足し続ける
        save_state(handler_input, state)
        speech = "{}の{}ランキングを、{}から再生します。".format(
            genre, term, speech_title(found[0]["title"]))
        return play_track(handler_input, speech, ids[0], wait_sec=SEARCH_PLAY_WAIT_SEC, prefetch=False)


class SearchPlayIntentHandler(AbstractRequestHandler):
    """「○○を流して」→ キーワードで曲を探して再生する"""
    def can_handle(self, handler_input):
        return is_intent_name("SearchPlayIntent")(handler_input)

    def handle(self, handler_input):
        slots = handler_input.request_envelope.request.intent.slots or {}
        slot = slots.get("query")
        query = clean_query(slot.value) if slot else None
        logger.info("query: %r (元: %r)", query, slot.value if slot else None)
        builder = handler_input.response_builder

        if query and normalize(query) in CANCEL_WORDS:
            return (builder.speak("わかりました。")
                    .set_should_end_session(True).response)

        if not query:
            return elicit_query(builder, "どの曲にしますか?")

        state = load_state(handler_input)

        is_fav, query = split_favorite(query)
        if is_fav and not query:
            # 「お気に入りを流して」→ お気に入り全曲
            reset_to_library(state)
            save_state(handler_input, state)
            return play_track(handler_input, "お気に入りを再生します。", state["order"][0])

        # 「音楽をかけて」のような一般的な言葉は、全曲再生にする
        if normalize(query) in GENERIC_WORDS:
            reset_to_library(state)
            save_state(handler_input, state)
            return play_track(handler_input, "再生します。", state["order"][0])

        if is_fav:
            hits = search_songs(query)
            if not hits:
                return elicit_query(
                    builder, "お気に入りに{}はありませんでした。もう一度、曲名を言ってください。".format(query))
            # 見つかった曲を先頭に、残りの曲をそのあとに並べる
            rest = [s for s in make_order(state["shuffle"]) if s not in hits]
            state["songs"], state["base"], state["radio"] = {}, None, None
            state["order"] = hits + rest
            save_state(handler_input, state)

            title = SONGS[hits[0]]["title"]
            if len(hits) == 1:
                speech = "{}を再生します。".format(title)
            else:
                speech = "{}曲見つかりました。{}から再生します。".format(len(hits), title)
            return play_track(handler_input, speech, hits[0])

        if hits:
            # 見つかった曲を先頭に、残りの曲をそのあとに並べる
            rest = [s for s in make_order(state["shuffle"]) if s not in hits]
            state["songs"], state["base"] = {}, None
            state["order"] = hits + rest
            save_state(handler_input, state)

            title = SONGS[hits[0]]["title"]
            if len(hits) == 1:
                speech = "{}を再生します。".format(title)
            else:
                speech = "{}曲見つかりました。{}から再生します。".format(len(hits), title)
            return play_track(handler_input, speech, hits[0])

        # 曲リストになければ、サーバー(ニコニコ)で検索する
        try:
            found = search_server(query)
        except Exception as e:
            logger.error("サーバー検索に失敗: %s", e)
            return (builder.speak("検索サーバーに接続できません。")
                    .set_should_end_session(True).response)
        if not found:
            return elicit_query(
                builder, "{}は見つかりませんでした。もう一度、曲名を言ってください。".format(query))

        # 見つかった曲(再生数の多い順)を、曲の情報ごと再生キューに入れる
        ids = [s["id"] for s in found]
        state["songs"] = {s["id"]: s for s in found}
        state["base"] = ids
        state["order"] = make_order(state["shuffle"], first=ids[0], ids=ids)
        state["radio"] = {"q": query, "used": [0], "recent": ids}   # 以降、このキーワードの曲を足し続ける
        save_state(handler_input, state)
        speech = "{}から再生します。".format(speech_title(found[0]["title"]))
        # 上位の曲は、サーバーが検索の時点で先に取得し始めている
        return play_track(handler_input, speech, ids[0],
                            wait_sec=SEARCH_PLAY_WAIT_SEC, prefetch=False)


class ResumeIntentHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return is_intent_name("AMAZON.ResumeIntent")(handler_input)

    def handle(self, handler_input):
        audio = handler_input.request_envelope.context.audio_player
        state = load_state(handler_input)   # 検索で見つけた曲を読み込むため、先に呼ぶ
        song_id = current_song_id(handler_input)
        if song_id is None:
            song_id = state["order"][0]
            offset = 0
        elif parse_wait_token(audio.token):
            offset = 0   # 待機音声の途中からは再開しない
        else:
            offset = audio.offset_in_milliseconds or 0
        return play_track(handler_input, None, song_id, offset=offset)


class StopHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return any(is_intent_name(n)(handler_input) for n in (
            "AMAZON.PauseIntent", "AMAZON.StopIntent", "AMAZON.CancelIntent"))

    def handle(self, handler_input):
        builder = handler_input.response_builder
        session = handler_input.request_envelope.session
        if session and not session.new:
            # 聞き返しの途中での「キャンセル」。再生中の曲は止めない
            return builder.speak("わかりました。").set_should_end_session(True).response
        return builder.add_directive(StopDirective()).set_should_end_session(True).response


class NextIntentHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return is_intent_name("AMAZON.NextIntent")(handler_input)

    def handle(self, handler_input):
        state = load_state(handler_input)
        current = current_song_id(handler_input)
        refill_radio(state, current)
        song_id = next_song(state, current, manual=True)
        save_state(handler_input, state)
        return play_track(handler_input, None, song_id)


class PreviousIntentHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return is_intent_name("AMAZON.PreviousIntent")(handler_input)

    def handle(self, handler_input):
        state = load_state(handler_input)
        song_id = prev_song(state, current_song_id(handler_input))
        return play_track(handler_input, None, song_id)


class PlaybackModeHandler(AbstractRequestHandler):
    """シャッフル・ループの設定変更"""
    SETTINGS = {
        "AMAZON.ShuffleOnIntent":  ("shuffle", True,  "シャッフルをオンにしました。"),
        "AMAZON.ShuffleOffIntent": ("shuffle", False, "シャッフルをオフにしました。"),
        "AMAZON.LoopOnIntent":     ("loop", "all",    "全曲ループをオンにしました。"),
        "AMAZON.LoopOffIntent":    ("loop", "off",    "ループをオフにしました。"),
        "LoopOneIntent":           ("loop", "one",    "1曲ループをオンにしました。"),
    }

    def can_handle(self, handler_input):
        return any(is_intent_name(n)(handler_input) for n in self.SETTINGS)

    def handle(self, handler_input):
        intent_name = handler_input.request_envelope.request.intent.name
        key, value, speech = self.SETTINGS[intent_name]
        state = load_state(handler_input)

        if intent_name == "AMAZON.LoopOnIntent":
            # 全曲ループ中にもう一度言うと1曲ループへ、1曲ループ中なら全曲ループへ切り替える
            if state["loop"] == "all":
                value, speech = "one", "1曲ループにしました。"
            elif state["loop"] == "one":
                value, speech = "all", "全曲ループにしました。"

        state[key] = value
        song_id = current_song_id(handler_input)
        if key == "shuffle":  # 今の曲を先頭にして、順番を作り直す
            state["order"] = make_order(value, first=song_id, ids=queue_base(state))
        save_state(handler_input, state)

        builder = handler_input.response_builder.speak(speech)
        audio = handler_input.request_envelope.context.audio_player
        activity = getattr(audio.player_activity, "value", audio.player_activity) if audio else None
        if song_id and activity == "PLAYING":
            # 同じ曲を同じ位置から再開(予約済みの次の曲も破棄され、新設定で予約し直される)
            try:
                builder.add_directive(build_play_directive(
                    song_id, PlayBehavior.REPLACE_ALL,
                    offset=audio.offset_in_milliseconds or 0))
            except StreamNotReady:
                pass   # 再生中の曲はそのまま続く(設定だけ変わる)
        return builder.set_should_end_session(True).response


class NearlyFinishedHandler(AbstractRequestHandler):
    """曲がそろそろ終わるとき、次の曲を予約する"""
    def can_handle(self, handler_input):
        return is_request_type("AudioPlayer.PlaybackNearlyFinished")(handler_input)

    def handle(self, handler_input):
        current_token = handler_input.request_envelope.request.token
        wait = parse_wait_token(current_token)
        if wait:
            return self.handle_wait(handler_input, current_token, *wait)
        state = load_state(handler_input)
        current = parse_song_id(current_token)
        refill_radio(state, current)   # 残りが少なければ、同じキーワードの曲を足す
        song_id = next_song(state, current, manual=False)
        save_state(handler_input, state)
        if song_id is None:  # ループなしで最後の曲まで来た → 予約せず、そのまま終了
            return handler_input.response_builder.response
        for _ in range(3):
            try:
                directive = build_play_directive(
                    song_id, PlayBehavior.ENQUEUE, previous_token=current_token,
                    wait_sec=ENQUEUE_WAIT_SEC)
                logger.info("NearlyFinished: %s -> %s", current_token, song_id)
                response = handler_input.response_builder.add_directive(directive).response
                prefetch_next(handler_input, song_id)   # さらにその次の曲を先読みする
                return response
            except StreamNotReady as e:
                logger.warning("次の曲を予約できません: %s (%s)", song_id, e.status)
                if e.status == "processing":   # 準備中なら、待機音声をはさんで再確認する
                    return handler_input.response_builder.add_directive(
                        build_wait_directive(song_id, 0, PlayBehavior.ENQUEUE, previous_token=current_token)).response
                if e.status != "error":   # 接続不可なら、予約せず終了
                    break
        return handler_input.response_builder.response

    def handle_wait(self, handler_input, token, song_id, retry):
        """待機音声が終わりかけ: 曲が用意できていれば予約し、まだなら待機音声を続ける"""
        builder = handler_input.response_builder
        state = load_state(handler_input)   # 検索で見つけた曲を読み込むため、先に呼ぶ
        for _ in range(3):
            if not get_song(song_id):
                break
            try:
                directive = build_play_directive(
                    song_id, PlayBehavior.ENQUEUE, previous_token=token,
                    wait_sec=WAIT_CHECK_SEC)
            except StreamNotReady as e:
                if e.status == "processing" and retry < WAIT_MAX_RETRY:
                    return builder.add_directive(build_wait_directive(
                        song_id, retry + 1, PlayBehavior.ENQUEUE, previous_token=token)).response
                if e.status == "error":   # 取得できない曲は飛ばして、次の曲を試す
                    song_id = next_song(state, song_id, manual=False)
                    retry = 0
                    if song_id is None:
                        break
                    continue
                logger.warning("待機のあとも準備できません: %s (%s)", song_id, e.status)
                break
            logger.info("待機から再生へ: %s", song_id)
            response = builder.add_directive(directive).response
            prefetch_next(handler_input, song_id)
            return response
        return builder.response


class AudioPlayerEventHandler(AbstractRequestHandler):
    """その他のAudioPlayerイベントは、ログだけ残して受け流す"""
    def can_handle(self, handler_input):
        return handler_input.request_envelope.request.object_type.startswith(
            "AudioPlayer.")

    def handle(self, handler_input):
        request = handler_input.request_envelope.request
        if request.object_type == "AudioPlayer.PlaybackFailed":
            logger.error("PlaybackFailed: %s", request)
        else:
            logger.info("AudioPlayer event: %s", request.object_type)
        return handler_input.response_builder.response


class SessionEndedRequestHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return is_request_type("SessionEndedRequest")(handler_input)

    def handle(self, handler_input):
        return handler_input.response_builder.response


class CatchAllExceptionHandler(AbstractExceptionHandler):
    def can_handle(self, handler_input, exception):
        return True

    def handle(self, handler_input, exception):
        logger.error(exception, exc_info=True)
        return (handler_input.response_builder
                .speak("すみません、うまくいきませんでした。").response)


class HelpHandler(AbstractRequestHandler):
    def can_handle(self, handler_input):
        return any(is_intent_name(n)(handler_input) for n in (
            "AMAZON.HelpIntent", "AMAZON.NavigateHomeIntent"))

    def handle(self, handler_input):
        return (handler_input.response_builder
                .speak("ニコプレーヤーで、曲名やキーワードを言うと、ニコニコ動画から探して流し続けます。ボーカロイドの週間ランキングを流して、のようにも言えます。次の曲、シャッフル、ループも使えます。")
                .set_should_end_session(False).response)


def debug_log(message):
    """届いたリクエストをS3の Debug/events.json に残す(直近40件)"""
    key = "Debug/events.json"
    try:
        try:
            lines = json.loads(s3_client.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        except Exception:
            lines = []
        lines.append("{} {}".format(
            datetime.datetime.utcnow().isoformat(timespec="seconds"), message))
        s3_client.put_object(
            Bucket=BUCKET, Key=key,
            Body=json.dumps(lines[-40:], ensure_ascii=False).encode("utf-8"))
    except Exception as e:
        logger.error("デバッグ記録に失敗: %s", e)


class DebugInterceptor(AbstractRequestInterceptor):
    def process(self, handler_input):
        r = handler_input.request_envelope.request
        parts = [r.object_type]
        intent = getattr(r, "intent", None)
        if intent:
            parts.append(intent.name)
        token = getattr(r, "token", None)
        if token:
            parts.append("token=" + token)
        err = getattr(r, "error", None)
        if err:
            parts.append("error=" + str(err))
        debug_log(" ".join(parts))


class LibraryInterceptor(AbstractRequestInterceptor):
    def process(self, handler_input):
        refresh_library()


sb = SkillBuilder()
sb.add_global_request_interceptor(LibraryInterceptor())
sb.add_global_request_interceptor(DebugInterceptor())
sb.add_request_handler(StartPlaybackHandler())
sb.add_request_handler(SearchPlayIntentHandler())
sb.add_request_handler(RankingPlayIntentHandler())
sb.add_request_handler(ResumeIntentHandler())
sb.add_request_handler(StopHandler())
sb.add_request_handler(NextIntentHandler())
sb.add_request_handler(PreviousIntentHandler())
sb.add_request_handler(PlaybackModeHandler())
sb.add_request_handler(NearlyFinishedHandler())
sb.add_request_handler(AudioPlayerEventHandler())
sb.add_request_handler(HelpHandler())
sb.add_request_handler(SessionEndedRequestHandler())
sb.add_exception_handler(CatchAllExceptionHandler())

lambda_handler = sb.lambda_handler()