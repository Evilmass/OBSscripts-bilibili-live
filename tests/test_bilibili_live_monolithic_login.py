"""扫码登录凭据从接口、配置文件到实际请求头的回归测试。"""

import ast
import pathlib
import tempfile
import types
import unittest
from unittest.mock import Mock
from urllib.parse import urlencode

import requests


SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "finishedProduct" / "bilibili_live_monolithic.py"


def load_login_code():
    """提取登录相关代码，避免执行 OBS 控件初始化和脚本启动逻辑。"""
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"), filename=str(SCRIPT))
    names = {
        "dict2cookie", "cookie2dict", "BilibiliUserLogsIn2ConfigFile",
        "BilibiliApiGeneric", "BilibiliApiMaster", "button_function_update_account_list",
    }
    nodes = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names:
            if node.name in {"BilibiliApiGeneric", "BilibiliApiMaster"}:
                methods = {"__init__", "poll", "get_nav_info"}
                node.body = [method for method in node.body if isinstance(method, ast.FunctionDef) and method.name in methods]
            nodes.append(node)
    imports = ast.parse(
        "from __future__ import annotations\n"
        "import json, pathlib, urllib.parse\n"
        "from urllib.parse import quote, parse_qs, urlparse\n"
    ).body
    module = ast.Module(body=imports + nodes, type_ignores=[])
    namespace = {"requests": types.SimpleNamespace(get=Mock(), exceptions=requests.exceptions), "log_save": Mock()}
    exec(compile(module, str(SCRIPT), "exec"), namespace)
    return namespace


def response(data, cookies=None):
    result = Mock()
    result.json.return_value = data
    result.cookies = requests.cookies.cookiejar_from_dict(cookies or {})
    return result


class LoginTests(unittest.TestCase):
    def setUp(self):
        self.code = load_login_code()
        self.temp_dir = tempfile.TemporaryDirectory(prefix=".login-test-", dir=SCRIPT.parent.parent / "tests")
        pathlib.Path(self.temp_dir.name).resolve().relative_to(SCRIPT.parent.parent / "tests")
        self.addCleanup(self.temp_dir.cleanup)
        self.config_path = pathlib.Path(self.temp_dir.name) / "config.json"
        self.code["GlobalVariableOfData"] = types.SimpleNamespace(
            scriptsDataDirpath=pathlib.Path(self.temp_dir.name),
            scriptsUsersConfigFilepath=self.config_path,
            sslVerification=True,
            script_settings=object(),
        )
        self.cookies = {
            "DedeUserID": "12345", "DedeUserID__ckMd5": "test-user-checksum",
            "SESSDATA": "regression%2Csample%2Fcredential%3D", "bili_jct": "test-csrf",
        }
        self.device_cookies = {"buvid3": "test-device", "b_nut": "1234567890"}
        self.get = self.code["requests"].get

    def store_user(self, cookies):
        config = self.code["BilibiliUserLogsIn2ConfigFile"](self.config_path)
        config.add_user(cookies)
        config.update_user(cookies)
        return config

    def test_encoded_sessdata_survives_poll_storage_and_nav_request(self):
        poll_response = response({"code": 0, "data": {"code": 0}}, self.cookies)
        device_response = response({}, self.device_cookies)

        def request(**kwargs):
            if "/qrcode/poll" in kwargs["url"]:
                return poll_response
            prepared = requests.Request("GET", kwargs["url"], headers=kwargs["headers"]).prepare()
            wire_cookies = dict(pair.split("=", 1) for pair in prepared.headers["Cookie"].split("; "))
            self.assertEqual(wire_cookies["SESSDATA"], self.cookies["SESSDATA"])
            if "/video/" in kwargs["url"]:
                return device_response
            return response({"code": 0, "data": {"isLogin": True, "uname": "测试账号"}})

        self.get.side_effect = request
        result = self.code["BilibiliApiGeneric"]().poll("test-qr-key")
        config = self.store_user(result["cookies"])
        cookie_header = self.code["dict2cookie"](config.get_cookies())
        nav = self.code["BilibiliApiMaster"](cookie_header).get_nav_info()
        self.assertTrue(nav["isLogin"])
        self.assertEqual(self.get.call_count, 3)

    def test_url_fallback_decodes_only_the_query_wrapper(self):
        url = "https://www.bilibili.com/?" + urlencode(self.cookies)
        self.get.side_effect = [
            response({"code": 0, "data": {"code": 0, "url": url}}),
            response({}, self.device_cookies),
        ]
        result = self.code["BilibiliApiGeneric"]().poll("test-qr-key")
        self.assertEqual(result["cookies"]["SESSDATA"], self.cookies["SESSDATA"])
        self.assertIn("SESSDATA=" + self.cookies["SESSDATA"], self.code["dict2cookie"](result["cookies"]))

    def test_login_cookies_take_priority_over_url_and_supplemental_response(self):
        stale_cookies = {key: "stale-value" for key in self.cookies}
        url = "https://www.bilibili.com/?" + urlencode(stale_cookies)
        self.get.side_effect = [
            response({"code": 0, "data": {"code": 0, "url": url, "refresh_token": "test-refresh"}},
                     {**self.cookies, "buvid3": "login-device"}),
            response({}, {**self.device_cookies, **stale_cookies}),
        ]
        result = self.code["BilibiliApiGeneric"]().poll("test-qr-key")
        for key, value in self.cookies.items():
            self.assertEqual(result["cookies"][key], value)
        self.assertEqual(result["cookies"]["buvid3"], "login-device")
        self.assertEqual(result["cookies"]["refresh_token"], "test-refresh")

    def test_existing_encoded_and_decoded_config_values(self):
        for stored, expected in [
            (self.cookies["SESSDATA"], self.cookies["SESSDATA"]),
            ("regression,sample=credential", "regression%2Csample%3Dcredential"),
        ]:
            with self.subTest(stored=stored):
                cookies = {**self.cookies, **self.device_cookies, "SESSDATA": stored}
                config = self.code["BilibiliUserLogsIn2ConfigFile"](self.config_path)
                if not config.get_cookies(12345):
                    config.add_user(cookies)
                config.update_user(cookies)
                header = self.code["dict2cookie"](config.get_cookies())
                self.assertIn("SESSDATA=" + expected, header)

    def test_unconfirmed_scan_does_not_fetch_device_cookies(self):
        self.get.return_value = response({"code": 0, "data": {"code": 86090}})
        self.assertEqual(self.code["BilibiliApiGeneric"]().poll("test-qr-key"), {"code": 86090, "cookies": {}})
        self.get.assert_called_once()

    def test_missing_login_field_returns_no_cookies(self):
        partial = {key: value for key, value in self.cookies.items() if key != "bili_jct"}
        self.get.return_value = response({"code": 0, "data": {"code": 0}}, partial)
        self.assertEqual(self.code["BilibiliApiGeneric"]().poll("test-qr-key")["cookies"], {})
        self.get.assert_called_once()

    def test_account_list_displays_valid_expired_and_signed_out_states(self):
        config = self.store_user({**self.cookies, **self.device_cookies})
        obs = Mock(OBS_TEXT_INFO=3, OBS_TEXT_INFO_NORMAL=0, OBS_TEXT_INFO_WARNING=1, OBS_TEXT_INFO_ERROR=2)
        obs.obs_property_visible.return_value = False
        obs.obs_property_enabled.return_value = False
        obs.obs_property_text_info_type.return_value = 0
        obs.obs_property_list_item_count.return_value = 0
        self.code["obs"] = obs
        self.code["textBox_type_name4textBox_type"] = {0: "正常信息", 1: "警告信息", 2: "错误信息"}
        widget = types.SimpleNamespace(
            Group=types.SimpleNamespace(account=types.SimpleNamespace(Obj="account")),
            TextBox=types.SimpleNamespace(loginStatus=types.SimpleNamespace(Obj="status")),
            ComboBox=types.SimpleNamespace(uid=types.SimpleNamespace(Obj="uid")),
            Button=types.SimpleNamespace(**{
                name: types.SimpleNamespace(Obj=name) for name in (
                    "login", "accountListUpdate", "qrAddAccount", "qrPictureDisplay",
                    "accountDelete", "accountBackup", "accountRestore", "logout",
                )
            }),
        )
        self.code["widget"] = widget
        cases = [
            ({"code": 0, "data": {"isLogin": True, "uname": "测试账号"}}, "测试账号 已登录", 0),
            ({"code": -101, "data": {"isLogin": False}}, "登录已失效，请重新扫码登录", 2),
            ({"code": -101, "data": {"isLogin": False}}, "未登录，请登录后点击【更新账号列表】", 1),
        ]
        for index, (nav_response, text, info_type) in enumerate(cases):
            with self.subTest(text=text):
                if index == 2:
                    config.update_user(None)
                self.get.return_value = response(nav_response)
                self.assertTrue(self.code["button_function_update_account_list"]())
                self.assertEqual(widget.TextBox.loginStatus.Text, text)
                self.assertEqual(widget.TextBox.loginStatus.Type, obs.OBS_TEXT_INFO)
                self.assertEqual(widget.TextBox.loginStatus.InfoType, info_type)


if __name__ == "__main__":
    unittest.main()
