"""bilibili_live_multi.py 全生命周期、性能优化与关键缺陷回归测试。"""

import asyncio
import importlib.util
import io
import json
import pathlib
import struct
import sys
import tempfile
import unittest
import warnings
from unittest.mock import Mock, patch

from PIL import Image
import requests


SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "finishedProduct" / "bilibili_live_multi.py"


class FakeObsProperty:
    def __init__(self, kind, name, description, prop_type=None):
        self.kind = kind
        self.name = name
        self.description = description
        self.prop_type = prop_type
        self.visible = True
        self.enabled = True
        self.info_type = 0
        self.min_val = 0
        self.max_val = 0
        self.step = 1
        self.suffix = ""
        self.long_description = ""
        self.items = []
        self.modified_callback = None
        self.button_type = 0
        self.url = ""


class FakeObsData:
    def __init__(self):
        self.values = {}
        self.released = False


class FakeObsSource:
    def __init__(self, source_id, name):
        self.source_id = source_id
        self.name = name
        self.updated_settings = None
        self.released = False


class FakeObsSceneItem:
    def __init__(self, source):
        self.source = source
        self.removed = False


class FakeObsScene:
    def __init__(self):
        self.items = []


class FakeObsModule:
    LOG_INFO = 100
    LOG_DEBUG = 200
    LOG_WARNING = 300
    LOG_ERROR = 400

    OBS_TEXT_DEFAULT = 0
    OBS_TEXT_PASSWORD = 1
    OBS_TEXT_MULTILINE = 2
    OBS_TEXT_INFO = 3

    OBS_TEXT_INFO_NORMAL = 0
    OBS_TEXT_INFO_WARNING = 1
    OBS_TEXT_INFO_ERROR = 2

    OBS_BUTTON_DEFAULT = 0
    OBS_BUTTON_URL = 1

    OBS_COMBO_TYPE_EDITABLE = 1
    OBS_COMBO_TYPE_LIST = 2
    OBS_COMBO_TYPE_RADIO = 3
    OBS_COMBO_FORMAT_STRING = 3

    OBS_PATH_FILE = 0
    OBS_PATH_FILE_SAVE = 1
    OBS_PATH_DIRECTORY = 2

    OBS_GROUP_NORMAL = 1
    OBS_GROUP_CHECKABLE = 2

    OBS_FRONTEND_EVENT_STREAMING_STARTING = 0
    OBS_FRONTEND_EVENT_STREAMING_STARTED = 1
    OBS_FRONTEND_EVENT_STREAMING_STOPPING = 2
    OBS_FRONTEND_EVENT_STREAMING_STOPPED = 3
    OBS_FRONTEND_EVENT_RECORDING_STARTING = 4
    OBS_FRONTEND_EVENT_RECORDING_STARTED = 5
    OBS_FRONTEND_EVENT_RECORDING_STOPPING = 6
    OBS_FRONTEND_EVENT_RECORDING_STOPPED = 7
    OBS_FRONTEND_EVENT_RECORDING_PAUSED = 8
    OBS_FRONTEND_EVENT_RECORDING_UNPAUSED = 9
    OBS_FRONTEND_EVENT_REPLAY_BUFFER_STARTING = 10
    OBS_FRONTEND_EVENT_REPLAY_BUFFER_STARTED = 11
    OBS_FRONTEND_EVENT_REPLAY_BUFFER_STOPPING = 12
    OBS_FRONTEND_EVENT_REPLAY_BUFFER_STOPPED = 13
    OBS_FRONTEND_EVENT_REPLAY_BUFFER_SAVED = 14
    OBS_FRONTEND_EVENT_SCENE_CHANGED = 15
    OBS_FRONTEND_EVENT_PREVIEW_SCENE_CHANGED = 16
    OBS_FRONTEND_EVENT_SCENE_LIST_CHANGED = 17
    OBS_FRONTEND_EVENT_TRANSITION_CHANGED = 18
    OBS_FRONTEND_EVENT_TRANSITION_STOPPED = 19
    OBS_FRONTEND_EVENT_TRANSITION_LIST_CHANGED = 20
    OBS_FRONTEND_EVENT_TRANSITION_DURATION_CHANGED = 21
    OBS_FRONTEND_EVENT_PROFILE_CHANGING = 22
    OBS_FRONTEND_EVENT_PROFILE_CHANGED = 23
    OBS_FRONTEND_EVENT_PROFILE_LIST_CHANGED = 24
    OBS_FRONTEND_EVENT_PROFILE_RENAMED = 25
    OBS_FRONTEND_EVENT_SCENE_COLLECTION_CHANGING = 26
    OBS_FRONTEND_EVENT_SCENE_COLLECTION_CHANGED = 27
    OBS_FRONTEND_EVENT_SCENE_COLLECTION_LIST_CHANGED = 28
    OBS_FRONTEND_EVENT_SCENE_COLLECTION_RENAMED = 29
    OBS_FRONTEND_EVENT_SCENE_COLLECTION_CLEANUP = 30
    OBS_FRONTEND_EVENT_STUDIO_MODE_ENABLED = 31
    OBS_FRONTEND_EVENT_STUDIO_MODE_DISABLED = 32
    OBS_FRONTEND_EVENT_EXIT = 33
    OBS_FRONTEND_EVENT_FINISHED_LOADING = 34
    OBS_FRONTEND_EVENT_SCRIPTING_SHUTDOWN = 35
    OBS_FRONTEND_EVENT_VIRTUALCAM_STARTED = 36
    OBS_FRONTEND_EVENT_VIRTUALCAM_STOPPED = 37
    OBS_FRONTEND_EVENT_TBAR_VALUE_CHANGED = 38
    OBS_FRONTEND_EVENT_SCREENSHOT_TAKEN = 39
    OBS_FRONTEND_EVENT_THEME_CHANGED = 40

    def __init__(self):
        self.logs = []
        self.streaming_active = False
        self.frontend_callbacks = []
        self.timers = []
        self.scene = FakeObsScene()
        self.created_sources = []
        self.created_data_objects = []

    def script_log(self, level, msg):
        self.logs.append((level, msg))

    def obs_properties_create(self):
        return []

    def obs_properties_add_bool(self, props, name, desc):
        prop = FakeObsProperty("bool", name, desc)
        props.append(prop)
        return prop

    def obs_properties_add_int(self, props, name, desc, min_v, max_v, step):
        prop = FakeObsProperty("int", name, desc)
        prop.min_val, prop.max_val, prop.step = min_v, max_v, step
        props.append(prop)
        return prop

    def obs_properties_add_int_slider(self, props, name, desc, min_v, max_v, step):
        return self.obs_properties_add_int(props, name, desc, min_v, max_v, step)

    def obs_property_int_set_suffix(self, prop, suffix):
        prop.suffix = suffix

    def obs_property_int_min(self, prop):
        return prop.min_val

    def obs_property_int_max(self, prop):
        return prop.max_val

    def obs_property_int_step(self, prop):
        return prop.step

    def obs_property_int_set_limits(self, prop, min_v, max_v, step):
        prop.min_val, prop.max_val, prop.step = min_v, max_v, step

    def obs_properties_add_text(self, props, name, desc, text_type):
        if text_type not in (self.OBS_TEXT_DEFAULT, self.OBS_TEXT_PASSWORD, self.OBS_TEXT_MULTILINE, self.OBS_TEXT_INFO):
            raise TypeError("invalid obs_text_type")
        prop = FakeObsProperty("text", name, desc, text_type)
        props.append(prop)
        return prop

    def obs_property_set_long_description(self, prop, desc):
        prop.long_description = desc

    def obs_properties_add_button(self, props, name, desc, callback):
        prop = FakeObsProperty("button", name, desc)
        prop.callback = callback
        props.append(prop)
        return prop

    def obs_property_button_set_type(self, prop, btype):
        prop.button_type = btype

    def obs_property_button_set_url(self, prop, url):
        prop.url = url

    def obs_properties_add_list(self, props, name, desc, combo_type, combo_format):
        prop = FakeObsProperty("list", name, desc, combo_type)
        props.append(prop)
        return prop

    def obs_properties_add_path(self, props, name, desc, path_type, filter_str, start_path):
        prop = FakeObsProperty("path", name, desc, path_type)
        props.append(prop)
        return prop

    def obs_properties_add_group(self, props, name, desc, group_type, group_props):
        prop = FakeObsProperty("group", name, desc, group_type)
        prop.group_props = group_props
        props.append(prop)
        return prop

    def obs_property_set_modified_callback(self, prop, cb):
        if prop is None:
            raise TypeError("obs_property_set_modified_callback received None")
        prop.modified_callback = cb

    def obs_property_modified(self, prop, settings):
        if prop.modified_callback:
            return prop.modified_callback(None, prop, settings)
        return False

    def obs_property_visible(self, prop):
        if prop is None:
            raise TypeError("obs_property_visible received None")
        return prop.visible

    def obs_property_set_visible(self, prop, val):
        if prop is None:
            raise TypeError("obs_property_set_visible received None")
        prop.visible = bool(val)

    def obs_property_enabled(self, prop):
        if prop is None:
            raise TypeError("obs_property_enabled received None")
        return prop.enabled

    def obs_property_set_enabled(self, prop, val):
        if prop is None:
            raise TypeError("obs_property_set_enabled received None")
        prop.enabled = bool(val)

    def obs_property_text_info_type(self, prop):
        return prop.info_type

    def obs_property_text_set_info_type(self, prop, info_type):
        prop.info_type = info_type

    def obs_property_list_item_count(self, prop):
        return len(prop.items)

    def obs_property_list_item_name(self, prop, idx):
        return prop.items[idx][0] if 0 <= idx < len(prop.items) else None

    def obs_property_list_item_string(self, prop, idx):
        return prop.items[idx][1] if 0 <= idx < len(prop.items) else None

    def obs_property_list_clear(self, prop):
        prop.items.clear()

    def obs_property_list_add_string(self, prop, name, val):
        if not isinstance(name, str) or not isinstance(val, str):
            raise TypeError("obs_property_list_add_string expects strings")
        prop.items.append((name, val))

    def obs_property_list_insert_string(self, prop, idx, name, val):
        if not isinstance(name, str) or not isinstance(val, str):
            raise TypeError("obs_property_list_insert_string expects strings")
        prop.items.insert(idx, (name, val))

    def obs_data_create(self):
        d = FakeObsData()
        self.created_data_objects.append(d)
        return d

    def obs_data_release(self, data):
        data.released = True

    def obs_data_get_bool(self, data, key):
        return bool(data.values.get(key, False))

    def obs_data_set_bool(self, data, key, val):
        data.values[key] = bool(val)

    def obs_data_get_int(self, data, key):
        return int(data.values.get(key, 0))

    def obs_data_set_int(self, data, key, val):
        data.values[key] = int(val)

    def obs_data_get_string(self, data, key):
        return str(data.values.get(key, ""))

    def obs_data_set_string(self, data, key, val):
        if not isinstance(val, str):
            raise TypeError(f"obs_data_set_string expects str for {key}, got {type(val).__name__}")
        data.values[key] = val

    def obs_source_create(self, source_id, name, settings, hotkey_data):
        src = FakeObsSource(source_id, name)
        self.created_sources.append(src)
        return src

    def obs_source_update(self, source, settings):
        source.updated_settings = dict(settings.values)

    def obs_source_release(self, source):
        source.released = True

    def obs_source_get_id(self, source):
        return source.source_id

    def obs_source_get_name(self, source):
        return source.name

    def obs_frontend_get_current_scene(self):
        return FakeObsSource("scene", "MainScene")

    def obs_scene_from_source(self, source):
        return self.scene

    def obs_scene_add(self, scene, source):
        item = FakeObsSceneItem(source)
        scene.items.append(item)
        return item

    def obs_scene_enum_items(self, scene):
        return list(scene.items)

    def obs_sceneitem_get_source(self, item):
        return item.source

    def obs_sceneitem_remove(self, item):
        item.removed = True
        if item in self.scene.items:
            self.scene.items.remove(item)

    def sceneitem_list_release(self, items):
        pass

    def obs_frontend_add_event_callback(self, cb):
        self.frontend_callbacks.append(cb)

    def obs_frontend_remove_event_callback(self, cb):
        if cb in self.frontend_callbacks:
            self.frontend_callbacks.remove(cb)

    def obs_frontend_streaming_active(self):
        return self.streaming_active

    def obs_frontend_streaming_start(self):
        self.streaming_active = True

    def obs_frontend_streaming_stop(self):
        self.streaming_active = False

    def timer_add(self, cb, interval_ms):
        self.timers.append((cb, interval_ms))

    def remove_current_callback(self):
        pass


def load_multi_module(fake_obs, script_dir):
    """在隔离环境中加载 bilibili_live_multi.py（注入 fake obspython，隔离脚本数据目录）。"""
    prev_obs = sys.modules.get("obspython")
    sys.modules["obspython"] = fake_obs
    try:
        spec = importlib.util.spec_from_file_location("bilibili_live_multi_test_mod", SCRIPT)
        mod = importlib.util.module_from_spec(spec)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", SyntaxWarning)
            spec.loader.exec_module(mod)
            syntax_warnings = [w for w in caught if issubclass(w.category, SyntaxWarning)]
            assert not syntax_warnings, f"Unexpected SyntaxWarnings: {syntax_warnings}"
        mod.script_path = lambda: f"{script_dir}\\"
        return mod
    finally:
        if prev_obs is None:
            sys.modules.pop("obspython", None)
        else:
            sys.modules["obspython"] = prev_obs


class TestBilibiliLiveMultiOptimizations(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmpdir.name)
        self.fake_obs = FakeObsModule()
        self.mod = load_multi_module(self.fake_obs, self.tmp_path)

    def tearDown(self):
        self.mod.Tools.close_http_sessions()
        self.tmpdir.cleanup()

    def test_no_dead_flask_or_common_titles_classes(self):
        self.assertFalse(hasattr(self.mod, "FlaskServer"))
        self.assertFalse(hasattr(self.mod, "CommonTitlesManager"))
        self.assertTrue(self.mod.widget.verification_number_controls)

    def test_http_session_pool_isolates_cookies(self):
        s1 = self.mod.Tools.get_http_session()
        s2 = self.mod.Tools.get_http_session()
        self.assertIs(s1, s2)
        self.assertIsInstance(s1.cookies.get_policy(), self.mod._NoCookiePolicy)
        # 验证 _NoCookiePolicy 禁止保存和回传 cookie
        policy = s1.cookies.get_policy()
        self.assertFalse(policy.set_ok(None, None))
        self.assertFalse(policy.return_ok(None, None))

    def test_dict_to_cookie_string_no_double_encoding(self):
        encoded = self.mod.Tools.dict_to_cookie_string({"SESSDATA": "abc%2C123%2A456", "bili_jct": "tok"})
        self.assertIn("SESSDATA=abc%2C123%2A456", encoded)
        self.assertNotIn("%252C", encoded)
        raw = self.mod.Tools.dict_to_cookie_string({"SESSDATA": "abc,123*456"})
        self.assertEqual(raw, "SESSDATA=abc%2C123%2A456")

    def test_qr_text8pil_img_preserves_stdout(self):
        sentinel_stdout = io.StringIO()
        original_stdout = sys.stdout
        sys.stdout = sentinel_stdout
        try:
            qr = self.mod.Tools.qr_text8pil_img("https://example.com/login")
            self.assertIs(sys.stdout, sentinel_stdout)
            self.assertEqual(sentinel_stdout.getvalue(), "")
            self.assertTrue(len(qr["str"]) > 0)
            self.assertIsNotNone(qr["img"])
        finally:
            sys.stdout = original_stdout

    def test_pil_image2zooming_scale_factor_validation_fixed(self):
        img = Image.new("RGB", (400, 200), color="white")
        zoomed = self.mod.Tools.pil_image2zooming(img, 2, scale_factor=2)
        self.assertEqual(zoomed.size, (200, 100))
        with self.assertRaises(ValueError):
            self.mod.Tools.pil_image2zooming(img, 2, scale_factor=1)
        with self.assertRaises(ValueError):
            self.mod.Tools.pil_image2zooming(img, 2, scale_factor=200)

    def test_check_ssl_verification_sends_browser_ua_and_accepts_http_lt_500(self):
        fake_session = Mock()
        fake_resp = Mock(status_code=200)
        fake_session.head.return_value = fake_resp
        with patch.object(self.mod.Tools, "get_http_session", return_value=fake_session):
            res = self.mod.Tools.check_ssl_verification()
        self.assertTrue(res["success"])
        _, kwargs = fake_session.head.call_args
        self.assertIn("Mozilla/5.0", kwargs["headers"]["User-Agent"])

        # 即使服务端返回 412，TLS 证书验证已通过
        fake_session.head.return_value = Mock(status_code=412)
        with patch.object(self.mod.Tools, "get_http_session", return_value=fake_session):
            res_412 = self.mod.Tools.check_ssl_verification()
        self.assertTrue(res_412["success"])

    def test_user_config_manager_first_user_auto_default_and_cache(self):
        cfg_path = self.tmp_path / "config.json"
        mgr = self.mod.BilibiliUserConfigManager(cfg_path)
        cookies = {
            "DedeUserID": "10001",
            "DedeUserID__ckMd5": "md5",
            "SESSDATA": "a,b,c",
            "bili_jct": "csrf1234567890123456789012345678",
            "buvid3": "buvid3_val",
            "b_nut": "1700000000",
        }
        res = mgr.add_user(cookies)
        self.assertTrue(res["success"])
        self.assertEqual(mgr.get_default_user_id(), "10001")

        # 再次添加第二个用户不应覆盖默认用户
        cookies2 = dict(cookies, DedeUserID="10002")
        res2 = mgr.add_user(cookies2)
        self.assertTrue(res2["success"])
        self.assertEqual(mgr.get_default_user_id(), "10001")

        # 默认用户不能直接删除，非默认用户可正常删除
        self.assertFalse(mgr.delete_user("10001")["success"])
        self.assertTrue(mgr.delete_user("10002")["success"])
        self.assertEqual(mgr.get_user_count(), 1)

    def test_common_data_manager_ignores_none_user_id(self):
        data_path = self.tmp_path / "commonData.json"
        cdm = self.mod.CommonDataManager(data_path)
        cdm.add_data(None, "danmuWssProt", "8765", 1)
        self.assertEqual(cdm.get_data(None, "danmuWssProt"), [])
        self.assertEqual(json.loads(data_path.read_text(encoding="utf-8")), {})

    def test_wbi_signa_caches_keys(self):
        self.mod.WbiSigna._wbi_keys_cache = None
        self.mod.WbiSigna._wbi_keys_ts = 0.0
        fake_session = Mock()
        fake_resp = Mock()
        fake_resp.raise_for_status.return_value = None
        fake_resp.json.return_value = {
            "data": {
                "wbi_img": {
                    "img_url": "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png",
                    "sub_url": "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png",
                }
            }
        }
        fake_session.get.return_value = fake_resp

        wbi = self.mod.WbiSigna({"User-Agent": "test"}, verify_ssl=True)
        with patch.object(self.mod.Tools, "get_http_session", return_value=fake_session):
            p1 = wbi.wbi({"id": 123})
            p2 = wbi.wbi({"id": 456})

        self.assertIn("w_rid", p1)
        self.assertIn("w_rid", p2)
        self.assertEqual(fake_session.get.call_count, 1)

    def test_clear_cache_clears_csrf_authenticator(self):
        cfg_path = self.tmp_path / "bilibili-live" / "config.json"
        self.mod.GlobalVariableOfData.scriptsDataDirpath = cfg_path.parent
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = cfg_path
        self.mod.clear_cache()

        # 未登录时 get_b_csrf_a 返回 None
        self.assertIsNone(self.mod.get_b_csrf_a())

        # 添加并登录用户后，clear_cache 必须清除 get_b_csrf_a 缓存
        self.mod.get_b_u_c_m().add_user({
            "DedeUserID": "20001",
            "DedeUserID__ckMd5": "md5",
            "SESSDATA": "s,e,s",
            "bili_jct": "0123456789abcdef0123456789abcdef",
            "buvid3": "b3",
            "b_nut": "123",
        })
        self.mod.clear_cache()
        csrf_auth = self.mod.get_b_csrf_a()
        self.assertIsNotNone(csrf_auth)
        self.assertEqual(csrf_auth.user_id, "20001")

    def test_get_uid_nickname_dict_keeps_user_on_network_error_and_deletes_on_expired(self):
        cfg_path = self.tmp_path / "bilibili-live" / "config.json"
        self.mod.GlobalVariableOfData.scriptsDataDirpath = cfg_path.parent
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = cfg_path
        self.mod.clear_cache()

        mgr = self.mod.get_b_u_c_m()
        mgr.add_user({
            "DedeUserID": "30001",
            "DedeUserID__ckMd5": "m1",
            "SESSDATA": "s1",
            "bili_jct": "c1",
            "buvid3": "b1",
            "b_nut": "n1",
        })
        mgr.add_user({
            "DedeUserID": "30002",
            "DedeUserID__ckMd5": "m2",
            "SESSDATA": "s2",
            "bili_jct": "c2",
            "buvid3": "b2",
            "b_nut": "n2",
        })

        # 30001 模拟网络超时（应保留），30002 模拟 -101 过期（应删除）
        def fake_nav(self_api):
            if self_api.user_id == "30001":
                return {"success": False, "error": "请求超时", "status_code": None}
            return {"success": False, "error": "账号未登录", "status_code": 200, "api_code": -101}

        with patch.object(self.mod.BilibiliSpecialApiManager, "get_nav_info", fake_nav), \
             patch.object(self.mod.BilibiliApiGeneric, "get_bilibili_user_card", return_value={"success": False}):
            self.mod.clear_cache()
            nick_dict = self.mod.get_uid_nickname_dict()

        self.assertIn("30001", nick_dict.values())
        self.assertNotIn("30002", nick_dict.values())
        self.assertTrue(self.mod.get_b_u_c_m().user_exists("30001"))
        self.assertFalse(self.mod.get_b_u_c_m().user_exists("30002"))

    def test_danmu_proto_decoder_caches_compiled_module(self):
        self.mod.DanmuProtoDecoder._online_rank_v3_mod = None
        self.mod.DanmuProtoDecoder._interact_word_v2_mod = None
        fake_mod = Mock()
        with patch.object(self.mod.Tools, "str_to_module", return_value=fake_mod) as mock_exec:
            m1 = self.mod.DanmuProtoDecoder._get_interact_word_v2_module()
            m2 = self.mod.DanmuProtoDecoder._get_interact_word_v2_module()
        self.assertIs(m1, m2)
        self.assertEqual(mock_exec.call_count, 1)

    def test_dedup_keeps_monotonic_ttl_on_duplicate(self):
        import time as _time
        dedup = self.mod.OptimizedMessageDeduplication(max_size=10, ttl_seconds=10)
        self.assertTrue(dedup.add("msg_a"))
        self.assertTrue(dedup.add("msg_b"))
        # 将 msg_a 设为 5 秒前（仍在 10 秒 TTL 内），重复加入时应返回 False 且将时间戳刷新至末尾保持单调递增
        first_hash = dedup._get_hash("msg_a")
        second_hash = dedup._get_hash("msg_b")
        older_ts = _time.time() - 5.0
        dedup.message_store[first_hash] = older_ts
        self.assertFalse(dedup.add("msg_a"))
        self.assertGreater(dedup.message_store[first_hash], older_ts)
        self.assertGreaterEqual(dedup.message_store[first_hash], dedup.message_store[second_hash])
        self.assertEqual(list(dedup.message_store.keys()), [second_hash, first_hash])

    def test_danmu_unpack_handles_binary_heartbeat_and_trailing_packet(self):
        client = self.mod.BiliDanmu._WebSocketClient("wss://example/sub", {}, 1, 0.1)
        received = []
        client.ordinaryBagCallable = lambda d: received.append(d)

        # 包 1: opt_code=3 二进制人气值 (含非 UTF-8 字节 0xff)
        body1 = b"\x00\x00\xff\x89"
        pkt1 = struct.pack(">IHHII", 16 + len(body1), 16, 1, 3, 1) + body1
        # 包 2: opt_code=5 JSON 弹幕包
        body2 = json.dumps({"cmd": "DANMU_MSG", "info": []}).encode("utf-8")
        pkt2 = struct.pack(">IHHII", 16 + len(body2), 16, 0, 5, 1) + body2

        async def run_unpack():
            await client.unpack(pkt1 + pkt2)
            # 异常零长度包不应死循环
            await client.unpack(b"\x00" * 16)
            await asyncio.sleep(0)

        asyncio.run(run_unpack())
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["cmd"], "DANMU_MSG")

    def test_websocket_server_broadcast_removes_broken_client(self):
        ws_server = self.mod.WebSocketServer()
        ok_client = Mock()
        bad_client = Mock()

        async def ok_send(msg):
            return None

        async def bad_send(msg):
            raise ConnectionResetError("closed")

        ok_client.send = ok_send
        bad_client.send = bad_send
        ws_server.connected_clients = {ok_client, bad_client}

        asyncio.run(ws_server.broadcast_message({"type": "danmu"}))
        self.assertIn(ok_client, ws_server.connected_clients)
        self.assertNotIn(bad_client, ws_server.connected_clients)

    def test_full_obs_lifecycle_checkbox_obj_and_browser_source(self):
        settings = self.fake_obs.obs_data_create()
        with patch.object(
            self.mod.Tools,
            "check_network_connection",
            return_value={"connected": True, "code": 0, "data": {}, "message": "ok"},
        ) as mock_net, patch.object(
            self.mod.Tools,
            "check_ssl_verification",
            return_value={"success": True, "code": 0, "data": {}, "message": "ok"},
        ) as mock_ssl:
            self.mod.script_defaults(settings)
            self.mod.script_load(settings)
            props = self.mod.script_properties()
            self.assertIsNotNone(props)

            # 所有 CheckBox 都必须正确绑定了 w.Obj（修复缺失赋值问题）
            for cb_widget in self.mod.widget.CheckBox:
                self.assertIsNotNone(cb_widget.Obj, f"CheckBox {cb_widget.Name} missing w.Obj")

            # 再次调用 script_defaults 应命中网络/SSL 缓存，不再重复发起网络探测
            self.mod.script_defaults(settings)
            self.assertEqual(mock_net.call_count, 1)
            self.assertEqual(mock_ssl.call_count, 1)

            # 未知 OBS 前端事件与未登录状态下的事件不应崩溃
            self.assertTrue(self.mod.trigger_frontend_event(99999))
            self.mod.widget.CheckBox.linkStreamLiveStart.Bool = True
            self.assertTrue(self.mod.trigger_frontend_event(self.fake_obs.OBS_FRONTEND_EVENT_STREAMING_STARTED))

            # 验证 script_description 在控件检测失败时显示正确文案
            orig_list = self.mod.widget.widget_list
            try:
                self.mod.widget.widget_list = []
                desc = self.mod.script_description()
                self.assertIn("控件构建错误", desc)
            finally:
                self.mod.widget.widget_list = orig_list

            # 验证弹幕端口校验
            self.fake_obs.obs_data_set_string(settings, self.mod.widget.TextBox.danmuWssProt.Name, "invalid")
            self.assertFalse(self.mod.ButtonFunction.button_function_confirm_danmu_wss_port())
            self.fake_obs.obs_data_set_string(settings, self.mod.widget.TextBox.danmuWssProt.Name, "9001")
            self.assertTrue(self.mod.ButtonFunction.button_function_confirm_danmu_wss_port())

            # 验证 add_danmu_browser 生成精简 HTML 且不污染 script_settings
            self.mod.widget.TextBox.danmuWssProt.Text = "9001"
            self.mod.widget.TextBox.danmuWebCss.Text = "body { margin: 0; }"
            ok = self.mod.ButtonFunction.button_function_add_danmu_browser()
            self.assertTrue(ok)
            danmu_html = (self.tmp_path / "bilibili-live" / "danmu.html").read_text(encoding="utf-8")
            self.assertIn("ws://localhost:9001", danmu_html)
            self.assertNotIn(".el-date-picker", danmu_html)
            self.assertIn("uName: '系统消息'", danmu_html)
            self.assertNotIn("url", settings.values)
            self.assertEqual(len(self.fake_obs.scene.items), 1)
            self.assertTrue(self.fake_obs.scene.items[0].source.updated_settings["url"].startswith("file:///"))

            # 验证移除浏览器源
            self.assertTrue(self.mod.ButtonFunction.button_function_remove_danmu_browser())
            self.assertEqual(len(self.fake_obs.scene.items), 0)

            # 验证 script_unload 写入日志文件
            self.mod.script_unload()
            log_files = list((self.tmp_path / "bilibili-live" / "log").glob("*.log"))
            self.assertEqual(len(log_files), 1)
            self.assertIn("已卸载: bilibili-live", log_files[0].read_text(encoding="utf-8"))

    def test_script_unload_safe_when_offline(self):
        self.mod.GlobalVariableOfData.scriptsLogDir = None
        self.mod.script_unload()
        log_files = list((self.tmp_path / "bilibili-live" / "log").glob("*.log"))
        self.assertEqual(len(log_files), 1)

    def test_logged_in_lifecycle_del_user_and_first_visibility_toggle(self):
        settings = self.fake_obs.obs_data_create()
        cfg_dir = self.tmp_path / "bilibili-live"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        (cfg_dir / "config.json").write_text(json.dumps({
            "default_user": "50001",
            "users": {
                "50001": {
                    "DedeUserID": "50001",
                    "DedeUserID__ckMd5": "m1",
                    "SESSDATA": "s1",
                    "bili_jct": "0123456789abcdef0123456789abcdef",
                    "buvid3": "b1",
                    "b_nut": "n1",
                }
            }
        }), encoding="utf-8")

        fake_areas = {
            "success": True,
            "data": [{"id": 3, "name": "手游", "list": [{"id": 255, "name": "明日方舟"}]}],
        }
        with patch.object(self.mod.Tools, "check_network_connection",
                          return_value={"connected": True, "code": 0, "data": {}, "message": "ok"}), \
             patch.object(self.mod.Tools, "check_ssl_verification",
                          return_value={"success": True, "code": 0, "data": {}, "message": "ok"}), \
             patch.object(self.mod.BilibiliSpecialApiManager, "get_nav_info",
                          return_value={"success": True, "data": {"uname": "测试主播", "isLogin": True}}), \
             patch.object(self.mod.BilibiliApiGeneric, "get_room_info_old",
                          return_value={"success": True, "data": {"roomStatus": 1, "roomid": 88888, "liveStatus": 0}}), \
             patch.object(self.mod.BilibiliApiGeneric, "get_room_base_info",
                          return_value={"success": True, "data": {
                              "room_id": 88888, "uid": 50001, "uname": "测试主播",
                              "title": "测试标题", "cover": "https://example.com/c.jpg",
                              "parent_area_id": 3, "parent_area_name": "手游",
                              "area_id": 255, "area_name": "明日方舟",
                          }}), \
             patch.object(self.mod.BilibiliSpecialApiManager, "get_room_news",
                          return_value={"success": True, "data": {"content": "测试公告"}}), \
             patch.object(self.mod.BilibiliApiGeneric, "get_anchor_common_areas",
                          return_value={"success": True, "data": [
                              {"id": "255", "name": "明日方舟", "parent_id": "3", "parent_name": "手游"}
                          ]}), \
             patch.object(self.mod.BilibiliApiGeneric, "get_area_obj_list", return_value=fake_areas), \
             patch.object(self.mod.BilibiliSpecialApiManager, "get_reserve_list",
                          return_value={"success": True, "data": {"list": []}}), \
             patch.object(self.mod.BilibiliSpecialApiManager, "get_room_emoticons",
                          return_value={"success": True, "data": {"data": [{"emoticons": []}]}}), \
             patch.object(self.mod.BilibiliApiGeneric, "get_bilibili_user_card") as mock_card:
            self.mod.script_defaults(settings)
            self.mod.script_properties()

            # get_nav_info 已含 uname，不应额外请求 get_bilibili_user_card
            self.assertEqual(mock_card.call_count, 0)
            # 封面上传按钮与脚本设置保存按钮应可见可用
            self.assertTrue(self.mod.widget.Button.roomCoverUpdate.Visible)
            self.assertTrue(self.mod.widget.Button.updateScriptSet.Visible)
            # 分区日志应只打印摘要，不包含完整原始列表字典
            area_logs = [m for _, m in self.fake_obs.logs if "获取B站直播分区信息" in m]
            self.assertTrue(any("共 1 个一级分区" in m for m in area_logs))

            # 首次取消勾选分组（此时 widgetVisibility 为 {}），应触发对应分组的局部可见性更新
            self.fake_obs.obs_data_set_bool(settings, self.mod.widget.Group.booking.Name, False)
            self.assertTrue(self.mod.ButtonFunction.button_function_set_widget_visibility())
            self.assertFalse(self.mod.widget.Button.liveBookingsCancel.Visible)

            # 删除当前默认账号后应刷新全部控件（不仅限 account_props），使 room/live 控件隐藏
            self.fake_obs.obs_data_set_string(settings, "uid_comboBox", "50001")
            self.assertTrue(self.mod.ButtonFunction.button_function_del_user())
            self.assertIsNone(self.mod.get_b_u_c_m().get_default_user_id())
            self.assertFalse(self.mod.widget.Group.live.Visible)
            self.assertFalse(self.mod.widget.Button.roomCoverUpdate.Visible)


if __name__ == "__main__":
    unittest.main()
