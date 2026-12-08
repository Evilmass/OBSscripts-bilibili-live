"""bilibili_live_monolithic.py 全生命周期与关键回归测试（使用严格模拟的 obspython）。"""

import hashlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

import requests


SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "finishedProduct" / "bilibili_live_monolithic.py"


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
        self.items = []  # list of (name, value)
        self.modified_callback = None
        self.button_type = 0
        self.url = ""


class FakeObsData:
    def __init__(self):
        self.values = {}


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

    def script_log(self, level, msg):
        self.logs.append((level, msg))

    def obs_properties_create(self):
        return []

    def obs_properties_add_bool(self, props, name, desc):
        prop = FakeObsProperty("bool", name, desc)
        props.append(prop)
        return prop

    def obs_properties_add_int(self, props, name, desc, min_v, max_v, step):
        if not all(isinstance(v, int) for v in (min_v, max_v, step)):
            raise TypeError("obs_properties_add_int expects ints")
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
            raise TypeError("in method 'obs_properties_add_text', argument 4 of type 'enum obs_text_type'")
        prop = FakeObsProperty("text", name, desc, text_type)
        props.append(prop)
        return prop

    def obs_properties_add_button(self, props, name, desc, callback):
        if not callable(callback):
            raise TypeError("obs_properties_add_button expects callable")
        prop = FakeObsProperty("button", name, desc)
        prop.callback = callback
        props.append(prop)
        return prop

    def obs_property_button_set_type(self, prop, btype):
        prop.button_type = btype

    def obs_property_button_type(self, prop):
        return prop.button_type

    def obs_property_button_set_url(self, prop, url):
        prop.url = url

    def obs_properties_add_list(self, props, name, desc, combo_type, combo_format):
        if combo_type not in (self.OBS_COMBO_TYPE_EDITABLE, self.OBS_COMBO_TYPE_LIST, self.OBS_COMBO_TYPE_RADIO):
            raise TypeError("in method 'obs_properties_add_list', argument 4 of type 'enum obs_combo_type'")
        prop = FakeObsProperty("list", name, desc, combo_type)
        props.append(prop)
        return prop

    def obs_properties_add_path(self, props, name, desc, path_type, filter_str, start_path):
        if path_type not in (self.OBS_PATH_FILE, self.OBS_PATH_FILE_SAVE, self.OBS_PATH_DIRECTORY):
            raise TypeError("in method 'obs_properties_add_path', argument 4 of type 'enum obs_path_type'")
        prop = FakeObsProperty("path", name, desc, path_type)
        props.append(prop)
        return prop

    def obs_properties_add_group(self, props, name, desc, group_type, group_props):
        if group_type not in (self.OBS_GROUP_NORMAL, self.OBS_GROUP_CHECKABLE):
            raise TypeError("in method 'obs_properties_add_group', argument 4 of type 'enum obs_group_type'")
        prop = FakeObsProperty("group", name, desc, group_type)
        prop.group_props = group_props
        props.append(prop)
        return prop

    def obs_property_set_modified_callback(self, prop, cb):
        if prop is None:
            raise TypeError("obs_property_set_modified_callback received None")
        prop.modified_callback = cb

    def obs_property_visible(self, prop):
        return prop.visible

    def obs_property_set_visible(self, prop, val):
        prop.visible = bool(val)

    def obs_property_enabled(self, prop):
        return prop.enabled

    def obs_property_set_enabled(self, prop, val):
        prop.enabled = bool(val)

    def obs_property_text_info_type(self, prop):
        return prop.info_type

    def obs_property_text_set_info_type(self, prop, info_type):
        if info_type not in (self.OBS_TEXT_INFO_NORMAL, self.OBS_TEXT_INFO_WARNING, self.OBS_TEXT_INFO_ERROR):
            raise TypeError("invalid obs_text_info_type")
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

    def obs_property_modified(self, prop, settings):
        return False

    def obs_data_get_string(self, data, key):
        return str(data.values.get(key, ""))

    def obs_data_set_string(self, data, key, val):
        if not isinstance(val, str):
            raise TypeError("in method 'obs_data_set_string', argument 3 of type 'char const *'")
        data.values[key] = val

    def obs_data_get_int(self, data, key):
        return int(data.values.get(key, 0))

    def obs_data_set_int(self, data, key, val):
        data.values[key] = int(val)

    def obs_data_get_bool(self, data, key):
        return bool(data.values.get(key, False))

    def obs_data_set_bool(self, data, key, val):
        data.values[key] = bool(val)

    def obs_frontend_streaming_active(self):
        return self.streaming_active

    def obs_frontend_streaming_start(self):
        self.streaming_active = True

    def obs_frontend_streaming_stop(self):
        self.streaming_active = False

    def obs_frontend_add_event_callback(self, cb):
        self.frontend_callbacks.append(cb)

    def obs_frontend_remove_event_callback(self, cb):
        if cb in self.frontend_callbacks:
            self.frontend_callbacks.remove(cb)

    def timer_add(self, cb, interval):
        self.timers.append((cb, interval))

    def remove_current_callback(self):
        pass


def load_monolithic_module():
    fake_obs = FakeObsModule()
    prev_obs = sys.modules.get("obspython")
    sys.modules["obspython"] = fake_obs
    try:
        spec = importlib.util.spec_from_file_location("bilibili_live_monolithic_under_test", SCRIPT)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod, fake_obs
    finally:
        if prev_obs is None:
            sys.modules.pop("obspython", None)
        else:
            sys.modules["obspython"] = prev_obs


def make_resp(data, status_code=200, cookies=None):
    r = Mock()
    r.status_code = status_code
    r.json.return_value = data
    r.raise_for_status.return_value = None
    r.cookies = requests.cookies.cookiejar_from_dict(cookies or {})
    return r


class MonolithicLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.mod, self.obs = load_monolithic_module()
        self.temp_dir = tempfile.TemporaryDirectory(prefix=".mono-test-", dir=SCRIPT.parent.parent / "tests")
        self.addCleanup(self.temp_dir.cleanup)
        self.data_dir = pathlib.Path(self.temp_dir.name) / "bilibili-live"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.mod.script_path = lambda: f"{self.temp_dir.name}\\"
        self.settings = FakeObsData()
        self.sample_cookies = {
            "DedeUserID": "12258089",
            "DedeUserID__ckMd5": "ckmd5",
            "SESSDATA": "abc%2Cdef%3D",
            "bili_jct": "csrf-token",
            "buvid3": "dev-buvid3",
            "b_nut": "1234567890",
        }

    def test_common_titles_manager_supports_multi_dict_format_and_preserves_other_keys(self):
        common_path = self.data_dir / "commonData.json"
        original = {
            "null": {"widgetVisibility": ["{}"]},
            "12258089": {
                "widgetVisibility": ["{}"],
                "danmuRoomid": ["1023256"],
                "title": ["打机", "what can i say"],
                "danmuWssProt": ["8765"],
            },
        }
        common_path.write_text(json.dumps(original, ensure_ascii=False, indent=2), encoding="utf-8")

        mgr = self.mod.CommonTitlesManager(self.data_dir)
        self.assertEqual(mgr.get_titles("12258089"), ["打机", "what can i say"])
        mgr.add_title("12258089", "新标题")
        self.assertEqual(mgr.get_titles("12258089"), ["新标题", "打机", "what can i say"])

        saved = json.loads(common_path.read_text(encoding="utf-8"))
        self.assertEqual(saved["12258089"]["title"], ["新标题", "打机", "what can i say"])
        self.assertEqual(saved["12258089"]["danmuRoomid"], ["1023256"])
        self.assertEqual(saved["12258089"]["danmuWssProt"], ["8765"])
        self.assertEqual(saved["null"], {"widgetVisibility": ["{}"]})

        mgr.clear_user_titles("12258089")
        saved_after_clear = json.loads(common_path.read_text(encoding="utf-8"))
        self.assertNotIn("title", saved_after_clear["12258089"])
        self.assertEqual(saved_after_clear["12258089"]["danmuRoomid"], ["1023256"])

    def test_config_manager_supports_multi_users_format_and_missing_device_cookies(self):
        cfg_path = self.data_dir / "config.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "default_user": "12258089",
                    "users": {
                        "12258089": {
                            **self.sample_cookies,
                            "last_updated": "2026-12-02T22:00:00",
                        }
                    },
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        cfg = self.mod.BilibiliUserLogsIn2ConfigFile(cfg_path)
        self.assertEqual(cfg.get_users(), {0: "12258089"})
        cookies = cfg.get_cookies()
        self.assertEqual(cookies["SESSDATA"], self.sample_cookies["SESSDATA"])
        self.assertNotIn("last_updated", cookies)

        # Adding a second user without buvid3/b_nut must succeed
        minimal_cookies = {
            "DedeUserID": "99999",
            "DedeUserID__ckMd5": "md5-2",
            "SESSDATA": "sess2",
            "bili_jct": "csrf2",
        }
        cfg.add_user(minimal_cookies)
        self.assertEqual(cfg.get_users(), {0: "12258089", 1: "99999"})

        # Logout clears both DefaultUser and default_user
        cfg.update_user(None)
        self.assertIsNone(cfg.get_cookies())
        raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        self.assertIsNone(raw["DefaultUser"])
        self.assertIsNone(raw["default_user"])

    def test_full_startup_with_multi_common_data_and_non_common_area(self):
        # Reproduce exact OBS crash scenario: multi-format commonData.json + area not in common_areas
        (self.data_dir / "commonData.json").write_text(
            json.dumps(
                {
                    "12258089": {
                        "widgetVisibility": ["{}"],
                        "title": ["打机", "what can i say"],
                    }
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        (self.data_dir / "config.json").write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": self.sample_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )

        def fake_get(**kwargs):
            url = kwargs["url"]
            if "/x/web-interface/nav" in url:
                return make_resp({"code": 0, "data": {"isLogin": True, "uname": "出云吖"}})
            if "/getRoomInfoOld" in url:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256, "title": "打机", "cover": "https://example.com/c.jpg"}})
            if "/getRoomBaseInfo" in url:
                return make_resp({
                    "code": 0,
                    "data": {
                        "by_room_ids": {
                            "1023256": {
                                "room_id": 1023256,
                                "title": "打机",
                                "cover": "https://example.com/c.jpg",
                                "parent_area_id": 2,
                                "parent_area_name": "网游",
                                "area_id": 86,
                                "area_name": "英雄联盟",
                            }
                        }
                    },
                })
            if "/getRoomNews" in url:
                return make_resp({"code": 0, "data": {"content": "公告内容"}})
            if "/getMyChooseArea" in url:
                # Note: does NOT contain current room area (2 / 86)!
                return make_resp({
                    "code": 0,
                    "data": [{"id": "578", "name": "怪物猎人", "parent_id": "6", "parent_name": "单机游戏"}],
                })
            if "/Area/getList" in url:
                return make_resp({
                    "code": 0,
                    "data": [
                        {"id": 2, "name": "网游", "list": [{"id": "86", "name": "英雄联盟"}]},
                        {"id": 6, "name": "单机游戏", "list": [{"id": "578", "name": "怪物猎人"}]},
                    ],
                })
            if "/GetReserveList" in url:
                return make_resp({"code": 0, "data": {"list": []}})
            raise AssertionError(f"Unexpected GET url: {url}")

        with patch.object(self.mod, "check_network_connection", return_value=True), \
             patch.object(self.mod, "check_ssl_verification", return_value=(True, "OK")), \
             patch.object(self.mod.requests, "get", side_effect=fake_get):
            self.assertTrue(self.mod.script_defaults(self.settings))
            self.mod.script_load(self.settings)
            props = self.mod.script_properties()
            self.assertIsNotNone(props)

            # CheckBox.liveBookingsDynamic.Obj must be assigned (previously missing w.Obj =)
            self.assertIsNotNone(self.mod.widget.CheckBox.liveBookingsDynamic.Obj)
            self.assertEqual(self.mod.widget.TextBox.loginStatus.Type, self.obs.OBS_TEXT_INFO)
            self.assertEqual(self.mod.widget.TextBox.loginStatus.InfoType, self.obs.OBS_TEXT_INFO_NORMAL)
            self.assertEqual(self.mod.widget.TextBox.loginStatus.Text, "出云吖 已登录")
            self.assertTrue(self.mod.widget.Button.roomCoverUpdate.Visible)

            # Updating account list must preserve loginStatus.Type == OBS_TEXT_INFO
            self.assertTrue(self.mod.button_function_update_account_list())
            self.assertEqual(self.mod.widget.TextBox.loginStatus.Type, self.obs.OBS_TEXT_INFO)
            self.assertEqual(self.mod.widget.TextBox.loginStatus.InfoType, self.obs.OBS_TEXT_INFO_NORMAL)
            # Re-running script_properties after update_account_list must not fail
            self.assertIsNotNone(self.mod.script_properties())

    def test_script_properties_survives_uninitialized_widgets(self):
        self.mod.GlobalVariableOfData.networkConnectionStatus = True
        self.mod.GlobalVariableOfData.script_settings = self.settings
        props = self.mod.script_properties()
        self.assertIsNotNone(props)
        self.assertEqual(self.mod.widget.TextBox.loginStatus.Type, self.obs.OBS_TEXT_INFO)

    def test_create_live_appointment_uses_checkbox_name(self):
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = self.data_dir / "config.json"
        self.mod.GlobalVariableOfData.script_settings = self.settings
        (self.data_dir / "config.json").write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": self.sample_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )
        # Initialize properties so UI objects exist
        self.mod.GlobalVariableOfData.networkConnectionStatus = True
        self.mod.script_properties()

        self.obs.obs_data_set_int(self.settings, "live_bookings_day_digitalSlider", 0)
        self.obs.obs_data_set_int(self.settings, "live_bookings_hour_digitalSlider", 1)
        self.obs.obs_data_set_int(self.settings, "live_bookings_minute_digitalSlider", 10)
        self.obs.obs_data_set_string(self.settings, "live_bookings_title_textBox", "测试预约")
        self.obs.obs_data_set_bool(self.settings, "live_bookings_dynamic_checkBox", True)

        posted = {}

        def fake_post(**kwargs):
            posted.update(kwargs["data"])
            return make_resp({"code": 0, "data": {"sid": 42}})

        def fake_get(**kwargs):
            if "/getRoomInfoOld" in kwargs["url"]:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256}})
            return make_resp({"code": 0, "data": {"list": []}})

        with patch.object(self.mod.requests, "post", side_effect=fake_post), \
             patch.object(self.mod.requests, "get", side_effect=fake_get):
            self.assertTrue(self.mod.button_function_creat_live_appointment(None, None))
            self.assertEqual(posted["create_dynamic"], "1")
            self.assertFalse(self.obs.obs_data_get_bool(self.settings, "live_bookings_dynamic_checkBox"))

    def test_rtmp_copy_error_handling_for_both_error_and_message_keys(self):
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = self.data_dir / "config.json"
        (self.data_dir / "config.json").write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": self.sample_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )
        with patch.object(self.mod.BilibiliApiMaster, "get_live_stream_info", return_value={"code": -101, "message": "账号未登录"}):
            self.assertTrue(self.mod.button_function_rtmp_address_copy(None, None))
        with patch.object(self.mod.BilibiliApiMaster, "get_live_stream_info", return_value={"code": -1, "error": "网络超时"}):
            self.assertFalse(self.mod.button_function_rtmp_stream_code_copy(None, None))

    def test_frontend_event_handles_unknown_event_and_logged_out_stop_streaming(self):
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = self.data_dir / "config.json"
        (self.data_dir / "config.json").write_text(json.dumps({"DefaultUser": None}), encoding="utf-8")
        # Unknown OBS frontend event id must not raise KeyError
        self.assertTrue(self.mod.trigger_frontend_event(9999))
        # Stopping stream while logged out must not crash
        self.mod.GlobalVariableOfData.streaming_active = True
        self.obs.streaming_active = False
        self.assertTrue(self.mod.trigger_frontend_event(self.obs.OBS_FRONTEND_EVENT_STREAMING_STOPPED))

    def test_qr_text8pil_img_preserves_sys_stdout(self):
        sentinel_stdout = io.StringIO()
        old_stdout = sys.stdout
        sys.stdout = sentinel_stdout
        try:
            qr = self.mod.qr_text8pil_img("https://example.com/qr")
            self.assertIs(sys.stdout, sentinel_stdout)
            self.assertTrue(qr["str"])
        finally:
            sys.stdout = old_stdout

    def test_poll_falls_back_to_spi_when_video_page_fails(self):
        def fake_get(**kwargs):
            url = kwargs["url"]
            if "/qrcode/poll" in url:
                return make_resp({"code": 0, "data": {"code": 0}}, cookies={
                    "DedeUserID": "12258089",
                    "DedeUserID__ckMd5": "ckmd5",
                    "SESSDATA": "abc%2Cdef",
                    "bili_jct": "csrf-token",
                })
            if "/video/" in url:
                raise requests.exceptions.Timeout("video page timed out")
            if "/finger/spi" in url:
                return make_resp({"code": 0, "data": {"b_3": "spi-buvid3", "b_4": "spi-buvid4"}})
            raise AssertionError(f"Unexpected GET url: {url}")

        with patch.object(self.mod.requests, "get", side_effect=fake_get):
            result = self.mod.BilibiliApiGeneric().poll("key")
            self.assertEqual(result["code"], 0)
            self.assertEqual(result["cookies"]["SESSDATA"], "abc%2Cdef")
            self.assertEqual(result["cookies"]["buvid3"], "spi-buvid3")

    def test_script_unload_creates_missing_log_dir(self):
        self.mod.GlobalVariableOfData.scriptsLogDir = None
        self.mod.script_unload()
        log_files = list((self.data_dir / "log").glob("*.log"))
        self.assertEqual(len(log_files), 1)

    def test_startup_survives_card_412_and_zero_area_and_logged_out_cached_title(self):
        # Case A: logged out with stale cached title in OBS settings must not pass None to obs_data_set_string
        self.obs.obs_data_set_string(self.settings, "room_commonTitles_comboBox", "旧标题")
        (self.data_dir / "config.json").write_text(json.dumps({"DefaultUser": None}), encoding="utf-8")
        with patch.object(self.mod, "check_network_connection", return_value=True), \
             patch.object(self.mod, "check_ssl_verification", return_value=(True, "OK")):
            self.assertTrue(self.mod.script_defaults(self.settings))
            self.assertIsNotNone(self.mod.script_properties())
            self.assertEqual(self.obs.obs_data_get_string(self.settings, "room_commonTitles_comboBox"), "")

        # Case B: expired login + /card 412 error + parent_area_id=0
        (self.data_dir / "config.json").write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": self.sample_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )

        def fake_get(**kwargs):
            url = kwargs["url"]
            if "/x/web-interface/nav" in url:
                return make_resp({"code": -101, "data": {"isLogin": False}})
            if "/x/web-interface/card" in url:
                return make_resp({"code": -412, "message": "风控拦截"})
            if "/getRoomInfoOld" in url:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256, "title": "新直播间"}})
            if "/getRoomBaseInfo" in url:
                return make_resp({
                    "code": 0,
                    "data": {"by_room_ids": {"1023256": {"room_id": 1023256, "title": "新直播间", "cover": "", "parent_area_id": 0, "parent_area_name": "", "area_id": 0, "area_name": ""}}},
                })
            if "/getMyChooseArea" in url:
                raise requests.exceptions.ConnectionError("network error")
            if "/Area/getList" in url:
                return make_resp({"code": 0, "data": [{"id": 2, "name": "网游", "list": [{"id": "86", "name": "英雄联盟"}]}]})
            raise AssertionError(f"Unexpected GET url: {url}")

        with patch.object(self.mod, "check_network_connection", return_value=True), \
             patch.object(self.mod, "check_ssl_verification", return_value=(True, "OK")), \
             patch.object(self.mod.requests, "get", side_effect=fake_get):
            self.assertTrue(self.mod.script_defaults(self.settings))
            self.assertIsNotNone(self.mod.script_properties())
            self.assertEqual(self.mod.widget.TextBox.loginStatus.Text, "登录已失效，请重新扫码登录")
            self.assertEqual(self.mod.widget.TextBox.loginStatus.InfoType, self.obs.OBS_TEXT_INFO_ERROR)

    def test_start_sub_area_handles_non_common_area_and_updates_enabled(self):
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = self.data_dir / "config.json"
        self.mod.GlobalVariableOfData.script_settings = self.settings
        self.mod.GlobalVariableOfData.networkConnectionStatus = True
        (self.data_dir / "config.json").write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": self.sample_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )
        self.mod.script_properties()
        self.obs.obs_data_set_string(self.settings, "room_subArea_comboBox", "86")

        call_state = {"changed": False}

        def fake_get(**kwargs):
            url = kwargs["url"]
            if "/getRoomInfoOld" in url:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256}})
            if "/getRoomBaseInfo" in url:
                area_id = 86 if call_state["changed"] else 578
                parent_id = 2 if call_state["changed"] else 6
                return make_resp({
                    "code": 0,
                    "data": {"by_room_ids": {"1023256": {"room_id": 1023256, "parent_area_id": parent_id, "parent_area_name": "网游", "area_id": area_id, "area_name": "英雄联盟"}}},
                })
            if "/getMyChooseArea" in url:
                return make_resp({"code": 0, "data": [{"id": "578", "name": "怪物猎人", "parent_id": "6", "parent_name": "单机游戏"}]})
            if "/Area/getList" in url:
                return make_resp({"code": 0, "data": [{"id": 2, "name": "网游", "list": [{"id": "86", "name": "英雄联盟"}]}]})
            raise AssertionError(f"Unexpected GET url: {url}")

        def fake_post(**kwargs):
            call_state["changed"] = True
            return make_resp({"code": 0, "message": "ok"})

        with patch.object(self.mod.requests, "get", side_effect=fake_get), \
             patch.object(self.mod.requests, "post", side_effect=fake_post):
            self.assertTrue(self.mod.button_function_start_sub_area())
            self.assertTrue(self.mod.widget.ComboBox.roomSubArea.Enabled)

    def test_start_live_pc_link_emulates_livehime_protocol_and_signs_type_2(self):
        self.mod.BilibiliApiMaster._livehime_version_cache = {"version": "", "build": 0, "ts": 0.0}
        cookie_str = self.mod.dict2cookie(self.sample_cookies)
        api = self.mod.BilibiliApiMaster(cookie=cookie_str, ssl_verification=True)
        self.assertEqual(api.buvid3, "dev-buvid3")
        original_headers = dict(api.headers)

        captured = {}

        def fake_get(**kwargs):
            url = kwargs["url"]
            if "getHomePageLiveVersion" in url:
                return make_resp({"code": 0, "data": {"curr_version": "8.15.0.11311", "build": 11311}})
            if "getRoomInfoOld" in url:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256}})
            raise AssertionError(f"Unexpected GET url: {url}")

        def fake_post(**kwargs):
            captured.update(kwargs)
            return make_resp({"code": 0, "data": {"change": 1, "rtmp": {"addr": "rtmp://a", "code": "k"}}})

        with patch.object(self.mod.requests, "get", side_effect=fake_get), \
             patch.object(self.mod.requests, "post", side_effect=fake_post):
            res = api.start_live(86, "pc_link")

        self.assertEqual(res["code"], 0)
        self.assertEqual(api.headers, original_headers)
        self.assertEqual(captured["timeout"], 30)

        headers = captured["headers"]
        self.assertEqual(
            headers["User-Agent"],
            "LiveHime/8.15.0.11311 os/Windows pc_app/livehime build/11311 osVer/10.0_x86_64",
        )
        self.assertEqual(headers["Content-Type"], "application/x-www-form-urlencoded")
        self.assertEqual(headers["buvid"], "dev-buvid3")
        self.assertRegex(
            headers["X-Event-TraceID"],
            r"^PC_LINK:[0-9a-f-]{36}:\d+$",
        )

        params = dict(captured["params"])
        self.assertEqual(params["type"], 2)
        self.assertEqual(params["build"], "11311")
        self.assertEqual(params["version"], "8.15.0.11311")
        self.assertEqual(params["platform"], "pc_link")
        self.assertEqual(params["room_id"], 1023256)
        self.assertEqual(params["area_v2"], 86)

        sign = params.pop("sign")
        query = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
        expected_sign = hashlib.md5((query + "af125a0d5279fd576c1b4418a3e8276d").encode("utf-8")).hexdigest()
        self.assertEqual(sign, expected_sign)

    def test_start_live_web_and_android_platforms_use_matching_headers(self):
        self.mod.BilibiliApiMaster._livehime_version_cache = {
            "version": "8.15.0.11311",
            "build": 11311,
            "ts": 9999999999.0,
        }
        api = self.mod.BilibiliApiMaster(cookie=self.mod.dict2cookie(self.sample_cookies))
        api._room_id = 1023256

        for platform, expected_ua_fragment in [
            ("web_link", "Chrome/120.0.0.0"),
            ("android_link", "BiliApp/7.20.0 (Android 13; Pixel 6)"),
        ]:
            with self.subTest(platform=platform):
                captured = {}

                def fake_post(**kwargs):
                    captured.update(kwargs)
                    return make_resp({"code": 0, "data": {}})

                with patch.object(self.mod.requests, "post", side_effect=fake_post):
                    res = api.start_live(86, platform)

                self.assertEqual(res["code"], 0)
                self.assertIn(expected_ua_fragment, captured["headers"]["User-Agent"])
                self.assertEqual(captured["headers"]["Content-Type"], "application/x-www-form-urlencoded")
                self.assertEqual(captured["headers"]["buvid"], "dev-buvid3")
                self.assertNotIn("X-Event-TraceID", captured["headers"])
                self.assertEqual(captured["params"]["type"], 2)
                self.assertEqual(captured["params"]["version"], "8.15.0.11311")
                self.assertEqual(captured["params"]["build"], "11311")

    def test_start_live_auto_supplements_and_persists_missing_buvid3(self):
        self.mod.BilibiliApiMaster._livehime_version_cache = {
            "version": "8.15.0.11311",
            "build": 11311,
            "ts": 9999999999.0,
        }
        legacy_cookies = {k: v for k, v in self.sample_cookies.items() if k != "buvid3"}
        cfg_path = self.data_dir / "config.json"
        cfg_path.write_text(
            json.dumps({"DefaultUser": "12258089", "12258089": legacy_cookies}, ensure_ascii=False),
            encoding="utf-8",
        )
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = cfg_path
        self.mod.GlobalVariableOfData.script_settings = self.settings
        self.obs.obs_data_set_string(self.settings, "room_subArea_comboBox", "86")
        self.obs.obs_data_set_string(self.settings, "live_streaming_platform_comboBox", "pc_link")

        captured_post = {}

        def fake_get(**kwargs):
            url = kwargs["url"]
            if "/finger/spi" in url:
                return make_resp({"code": 0, "data": {"b_3": "auto-buvid3-xyz", "b_4": "auto-buvid4"}})
            if "/getRoomInfoOld" in url:
                return make_resp({"code": 0, "data": {"roomStatus": 1, "liveStatus": 0, "roomid": 1023256}})
            raise AssertionError(f"Unexpected GET url: {url}")

        def fake_post(**kwargs):
            captured_post.update(kwargs)
            return make_resp({"code": 60024, "message": "需要人脸认证"})

        with patch.object(self.mod, "button_function_change_live_room_title"), \
             patch.object(self.mod, "button_function_change_live_room_news"), \
             patch.object(self.mod, "button_function_start_sub_area"), \
             patch.object(self.mod, "button_function_face_auth") as mock_face_auth, \
             patch.object(self.mod.requests, "get", side_effect=fake_get), \
             patch.object(self.mod.requests, "post", side_effect=fake_post):
            self.assertTrue(self.mod.button_function_start_live())
            mock_face_auth.assert_called_once()

        self.assertEqual(captured_post["headers"]["buvid"], "auto-buvid3-xyz")
        self.assertIn("buvid3=auto-buvid3-xyz", captured_post["headers"]["cookie"])
        saved_cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        self.assertEqual(saved_cfg["12258089"]["buvid3"], "auto-buvid3-xyz")

    def test_get_latest_livehime_version_caches_and_falls_back(self):
        self.mod.BilibiliApiMaster._livehime_version_cache = {"version": "", "build": 0, "ts": 0.0}
        api = self.mod.BilibiliApiMaster(cookie=self.mod.dict2cookie(self.sample_cookies))

        with patch.object(self.mod.requests, "get", side_effect=requests.exceptions.Timeout("timeout")):
            self.assertEqual(api.get_latest_livehime_version(), ("7.64.0.10819", 10819))

        with patch.object(
            self.mod.requests,
            "get",
            return_value=make_resp({"code": 0, "data": {"curr_version": "8.20.0.12000", "build": 12000}}),
        ) as mock_get:
            self.assertEqual(api.get_latest_livehime_version(), ("8.20.0.12000", 12000))
            self.assertEqual(api.get_latest_livehime_version(), ("8.20.0.12000", 12000))
            self.assertEqual(mock_get.call_count, 1)

    def test_button_function_face_auth_handles_logged_out_state(self):
        cfg_path = self.data_dir / "config.json"
        cfg_path.write_text(json.dumps({"DefaultUser": None}), encoding="utf-8")
        self.mod.GlobalVariableOfData.scriptsUsersConfigFilepath = cfg_path
        # Must not raise KeyError when no user is logged in
        self.mod.button_function_face_auth()


if __name__ == "__main__":
    unittest.main()
