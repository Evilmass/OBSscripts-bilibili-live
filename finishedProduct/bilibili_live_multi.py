# coding=utf-8
#         Copyright (C) 2024  lanyangyin
#
#         This program is free software: you can redistribute it and/or modify
#         it under the terms of the GNU General Public License as published by
#         the Free Software Foundation, either version 3 of the License, or
#         (at your option) any later version.
#
#         This program is distributed in the hope that it will be useful,
#         but WITHOUT ANY WARRANTY; without even the implied warranty of
#         MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#         GNU General Public License for more details.
#
#         You should have received a copy of the GNU General Public License
#         along with this program.  If not, see <https://www.gnu.org/licenses/>.
#         2436725966@qq.com
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
import asyncio
import base64
import hashlib
import io
import json
import os
import pathlib
import random
import re
import socket
import ssl
import string
import struct
import sys
import threading
import time
import types
import urllib
import urllib.request
import zlib
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import lru_cache, reduce
import http.cookiejar
from pathlib import Path
from typing import Optional, Dict, Literal, Union, List, Any, Callable, Iterator, TypedDict, Set
from urllib.error import URLError
from urllib.parse import quote, unquote, parse_qs, urlparse

import pyperclip as cb
import qrcode.main  # 必须这样，不能只 import qrcode
import requests
from requests.adapters import HTTPAdapter
import websockets
from PIL import Image, ImageOps
from requests.exceptions import SSLError

import obspython as obs


def script_path():
    """
    用于获取脚本所在文件夹的路径，这其实是一个obs插件内置函数，
    只在obs插件指定的函数内部使用有效,
    这里构建这个函数是没必要的，写在这里只是为了避免IDE出现error提示
    """
    return f"{Path(__file__).parent}\\"


# import 结束 ====================================================================================================


class _NoCookiePolicy(http.cookiejar.DefaultCookiePolicy):
    """禁止连接池 Session 自动保存/回传 Cookie，避免多账号串号"""

    def set_ok(self, cookie, request):
        return False

    def return_ok(self, cookie, request):
        return False


_HTTP_SESSION_LOCAL = threading.local()
_HTTP_SESSIONS_REGISTRY: List[requests.Session] = []
_HTTP_SESSIONS_LOCK = threading.Lock()
_DEFAULT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


class NetworkErrorCode:
    """定义网络错误码"""
    NETWORK_CONNECTION_SUCCESS: int = 0
    "网络连接成功"
    NETWORK_DNS_FAILED: int = 1
    "DNS 连接失败"
    NETWORK_ALL_SERVICES_FAILED: int = 2
    "所有服务连接尝试失败"
    NETWORK_HTTP_FAILED: int = 3
    "HTTP 连接失败"


class SslErrorCode:
    """定义ssl错误码"""
    SSL_VERIFICATION_SUCCESS: int = 0
    """SSL验证成功"""
    SSL_CERTIFICATE_ERROR: int = 1
    """SSL证书错误"""
    SSL_NETWORK_ERROR: int = 2
    """SSL网络错误"""
    SSL_UNKNOWN_ERROR: int = 3
    """SSL未知错误"""


# 工具类函数
def _sanitize_headers_for_log(headers) -> Dict[str, Any]:
    sanitized = {}
    for key, value in dict(headers).items():
        if key.lower() in {"cookie", "set-cookie", "authorization"}:
            sanitized[key] = "<redacted>"
        else:
            sanitized[key] = value
    return sanitized


def log_request(title, method, url, headers, params=None, data=None):
    log_save(obs.LOG_DEBUG, f"[{title}] {method} {url}")
    if headers:
        log_save(obs.LOG_DEBUG, f"[{title}] Headers: {json.dumps(_sanitize_headers_for_log(headers), ensure_ascii=False)}")
    if params:
        log_save(obs.LOG_DEBUG, f"[{title}] Params: {json.dumps(params, ensure_ascii=False)}")
    if data:
        log_save(obs.LOG_DEBUG, f"[{title}] Data: {json.dumps(data, ensure_ascii=False)}")


def log_response(title, response):
    log_save(obs.LOG_DEBUG, f"[{title}] Status: {response.status_code}")
    log_save(obs.LOG_DEBUG, f"[{title}] Headers: {json.dumps(_sanitize_headers_for_log(response.headers), ensure_ascii=False)}")
    cookie_keys = list(response.cookies.get_dict().keys())
    if cookie_keys:
        log_save(obs.LOG_DEBUG, f"[{title}] Cookie keys: {cookie_keys}")


class Tools:
    """工具函数"""

    @staticmethod
    def get_http_session() -> requests.Session:
        """获取当前线程复用的 HTTP 连接池 Session（禁用自动 Cookie 存储，避免多账号串号）"""
        session = getattr(_HTTP_SESSION_LOCAL, "session", None)
        if session is None:
            session = requests.Session()
            session.cookies.set_policy(_NoCookiePolicy())
            adapter = HTTPAdapter(pool_connections=10, pool_maxsize=20)
            session.mount("http://", adapter)
            session.mount("https://", adapter)
            _HTTP_SESSION_LOCAL.session = session
            with _HTTP_SESSIONS_LOCK:
                _HTTP_SESSIONS_REGISTRY.append(session)
        return session

    @staticmethod
    def close_http_sessions() -> None:
        """关闭所有线程创建的 HTTP 连接池 Session"""
        with _HTTP_SESSIONS_LOCK:
            sessions = list(_HTTP_SESSIONS_REGISTRY)
            _HTTP_SESSIONS_REGISTRY.clear()
        for session in sessions:
            try:
                session.close()
            except Exception:
                pass
        if hasattr(_HTTP_SESSION_LOCAL, "session"):
            delattr(_HTTP_SESSION_LOCAL, "session")

    @staticmethod
    def check_network_connection() -> Dict[str, Union[Dict[str, Union[bool, list, float, str]], bool, str, int]]:
        """
        检查网络连接，通过多个服务提供者的链接验证

        Returns:
            dict: 包含以下键的字典:
                - 'connected': bool, 网络是否连通
                - 'code': int, 错误码 (0表示成功)
                - 'data': dict, 包含详细信息如延迟、使用的服务等
                - 'message': str, 描述性消息
        """
        result: Dict[str, Union[Dict[str, Union[bool, list, float, str]], NetworkErrorCode, bool, str, int]] = {
            'connected': False,
            'code': NetworkErrorCode.NETWORK_ALL_SERVICES_FAILED,
            'data': {
                'dns_checked': False,
                'services_checked': [],
                'successful_service': None,
                'latency_ms': None
            },
            'message': '所有连接尝试均失败'
        }

        # 1. 首先尝试快速DNS连接检查
        try:
            start_time = time.time()
            with socket.create_connection(("119.29.29.29", 53), timeout=3):  # 修改了DNS服务器为国内外都能用的腾讯云  @Phiomoe
                pass
            elapsed = (time.time() - start_time) * 1000

            result['connected'] = True
            result['code'] = NetworkErrorCode.NETWORK_CONNECTION_SUCCESS
            result['data']['dns_checked'] = True
            result['data']['latency_ms'] = elapsed
            # result['data']['successful_service'] = 'DNS (8.8.8.8:53)'
            result['data']['successful_service'] = 'DNS (119.29.29.29:53)'  # 修改了DNS服务器为国内外都能用的腾讯云  @Phiomoe
            result['message'] = f'DNS连接成功，延迟: {elapsed:.2f}ms'

            return result
        except OSError as e:
            result['code'] = NetworkErrorCode.NETWORK_DNS_FAILED
            result['message'] = f'DNS连接失败: {str(e)}'
            # 继续尝试其他方法

        # 2. 尝试多个服务提供者的链接
        test_services = [
            {"url": "https://www.bilibili.com/", "provider": "Bilibili"},
            # {"url": "http://www.msftconnecttest.com/connecttest.txt", "provider": "Microsoft"},
            # {"url": "http://connect.rom.miui.com/generate_204", "provider": "小米"},
            # {"url": "http://connectivitycheck.platform.hicloud.com/generate_204", "provider": "华为"},
            # {"url": "http://wifi.vivo.com.cn/generate_204", "provider": "Vivo"},
            # {"url": "http://detectportal.firefox.com/success.txt", "provider": "Firefox"},
            # {"url": "http://cp.cloudflare.com/", "provider": "Cloudflare"},
            # {"url": "http://www.gstatic.com/generate_204", "provider": "Google"},
            # {"url": "http://www.google-analytics.com/generate_204", "provider": "Google"},
            # {"url": "http://connectivitycheck.gstatic.com/generate_204", "provider": "Google"},
            # {"url": "http://captive.apple.com", "provider": "Apple"},
            # {"url": "http://www.v2ex.com/generate_204", "provider": "V2ex"}
        ]  # 更改了网络检测的节点顺序，提高国内外都能使用的微软节点的优先级  @Phiomoe

        for service in test_services:
            url = service["url"]
            provider = service["provider"]

            service_result = {
                'provider': provider,
                'url': url,
                'success': False,
                'error': None,
                'status_code': None
            }

            try:
                # 发送HEAD请求减少数据传输量
                start_time = time.time()
                req = urllib.request.Request(url, method="HEAD")
                with urllib.request.urlopen(req, timeout=3) as response:
                    elapsed = (time.time() - start_time) * 1000

                    # 检查响应状态
                    if response.status < 500:  # 排除服务器错误
                        result['connected'] = True
                        result['code'] = NetworkErrorCode.NETWORK_CONNECTION_SUCCESS
                        result['data']['successful_service'] = provider
                        result['data']['latency_ms'] = elapsed
                        result['message'] = f'通过 {provider} 服务连接成功，延迟: {elapsed:.2f}ms'

                        service_result['success'] = True
                        service_result['status_code'] = response.status
                        result['data']['services_checked'].append(service_result)

                        return result
                    else:
                        service_result['error'] = f'服务器错误: 状态码 {response.status}'
                        service_result['status_code'] = response.status
            except TimeoutError:
                service_result['error'] = '连接超时 (3秒)'
            except ConnectionError:
                service_result['error'] = '连接错误 (网络问题)'
            except URLError as e:
                service_result['error'] = f'URL错误: {str(e.reason)}'
            except Exception as e:
                service_result['error'] = f'未知错误: {str(e)}'

            result['data']['services_checked'].append(service_result)

        # 3. 最后尝试基本HTTP连接
        http_result = {
            'provider': 'example.com',
            'url': 'http://example.com',
            'success': False,
            'error': None,
            'status_code': None
        }

        try:
            start_time = time.time()
            with urllib.request.urlopen("http://example.com", timeout=3) as response:
                elapsed = (time.time() - start_time) * 1000
                status_code = response.status

            result['connected'] = True
            result['code'] = NetworkErrorCode.NETWORK_CONNECTION_SUCCESS
            result['data']['successful_service'] = 'example.com'
            result['data']['latency_ms'] = elapsed
            result['message'] = f'HTTP连接成功! 耗时: {elapsed:.2f}ms'

            http_result['success'] = True
            http_result['status_code'] = status_code
            result['data']['services_checked'].append(http_result)

            return result
        except URLError as e:
            http_result['error'] = f'URL错误: {str(e.reason)}'
            result['code'] = NetworkErrorCode.NETWORK_HTTP_FAILED
            result['message'] = f'所有连接尝试失败: {str(e)}'
        except Exception as e:
            http_result['error'] = f'未知错误: {str(e)}'
            result['code'] = NetworkErrorCode.NETWORK_HTTP_FAILED
            result['message'] = f'所有连接尝试失败: {str(e)}'

        result['data']['services_checked'].append(http_result)
        return result

    @staticmethod
    def check_ssl_verification(test_url="https://api.bilibili.com",
                               timeout=5) -> Dict[str, Union[str, int, bool, Dict[str, Optional[Union[str, int, bool]]]]]:
        """
        检测 SSL 证书验证是否可用

        参数:
        test_url (str): 用于测试的 URL（默认为 Bilibili API）
        timeout (int): 测试请求的超时时间（秒）

        返回:
        dict: 包含以下键的字典:
            - 'success': bool, SSL 验证是否成功
            - 'code': int, 错误码
            - 'data': dict, 包含测试URL、响应状态码等详细信息
            - 'message': str, 描述性消息
        """
        result: Dict[str, Union[str, int, bool, SslErrorCode, Dict[str, Optional[Union[str, int, bool]]]]] = {
            'success': True,
            'code': SslErrorCode.SSL_VERIFICATION_SUCCESS,
            'data': {
                'test_url': test_url,
                'timeout': timeout,
                'status_code': None,
                'ssl_verification_enabled': True
            },
            'message': 'SSL 证书验证正常'
        }

        try:
            # 尝试使用 SSL 验证进行请求（附带浏览器 UA 避免 B 站返回 412）
            response = Tools.get_http_session().head(
                test_url,
                headers={"User-Agent": _DEFAULT_BROWSER_UA},
                timeout=timeout,
                verify=True  # 强制启用验证
            )

            # 记录响应状态码；只要 HTTPS 握手成功收到服务端响应，SSL 证书验证即为通过
            result['data']['status_code'] = response.status_code

            if response.status_code >= 500:
                result['success'] = False
                result['code'] = SslErrorCode.SSL_NETWORK_ERROR
                result['message'] = f"测试请求返回服务端错误状态: {response.status_code}"

        except SSLError as e:
            # 捕获 SSL 验证错误
            result['success'] = False
            result['code'] = SslErrorCode.SSL_CERTIFICATE_ERROR
            result['data']['ssl_verification_enabled'] = False
            result['message'] = f"SSL 证书验证失败: {str(e)}"

            # 禁用 SSL 验证警告
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

            # 配置全局 SSL 上下文为不验证
            try:
                ssl._create_default_https_context = ssl._create_unverified_context
                result['data']['ssl_context_modified'] = True
            except Exception as context_error:
                result['data']['ssl_context_modified'] = False
                result['message'] += f"。配置全局 SSL 上下文失败: {str(context_error)}"

        except requests.exceptions.RequestException as e:
            # 其他网络错误
            result['success'] = False
            result['code'] = SslErrorCode.SSL_NETWORK_ERROR
            result['data']['ssl_verification_enabled'] = False
            result['message'] = f"网络请求错误: {str(e)}"

        except Exception as e:
            # 其他未知错误
            result['success'] = False
            result['code'] = SslErrorCode.SSL_UNKNOWN_ERROR
            result['data']['ssl_verification_enabled'] = False
            result['message'] = f"未知错误: {str(e)}"

        return result

    @staticmethod
    def get_future_timestamp(days=0, hours=0, minutes=0):
        """
        获取当前时间加上指定天数、小时、分钟后的10位Unix时间戳

        参数:
        days (int): 要添加的天数
        hours (int): 要添加的小时数
        minutes (int): 要添加的分钟数

        返回:
        int: 10位Unix时间戳（秒级）
        """
        # 获取当前时间（本地时区）
        current_time = datetime.now()

        # 创建时间增量（x天y小时z分钟）
        time_delta = timedelta(
            days=days,
            hours=hours,
            minutes=minutes
        )

        # 计算未来时间
        future_time = current_time + time_delta

        # 转换为Unix时间戳（10位整数）
        timestamp = int(future_time.timestamp())

        return timestamp

    @staticmethod
    def url2pillow_image(url: str, headers: Dict[str, str], verify_ssl: bool = True) -> Dict[str, Any]:
        """
        将url图片转换为 pillow_image 实例

        Args:
            url: 图片的网络直链
            headers: 请求头
            verify_ssl: 默认启用 SSL 验证

        Returns:
            字典包含:
            - 'PilImg': 成功时为Pillow图像对象，失败时为None
            - 'code': 成功时为HTTP状态码 200，失败时为HTTP状态码（如果有）或自定义错误码
            - 'Message': 成功时为"Success"，失败时为错误信息
        """
        try:
            with Tools.get_http_session().get(url, headers=headers, stream=True, verify=verify_ssl, timeout=15) as response:
                response.raise_for_status()
                image_data = io.BytesIO()
                for chunk in response.iter_content(chunk_size=8192):
                    image_data.write(chunk)
                image_data.seek(0)
                img = Image.open(image_data)
                img.load()
                return {
                    "PilImg": img,
                    "code": response.status_code,
                    "Message": "Success"
                }
        except requests.exceptions.RequestException as e:
            # 如果有响应，则使用实际的状态码，否则使用自定义网络错误码
            if hasattr(e, 'response') and e.response is not None:
                status_code = e.response.status_code
            else:
                status_code = 0
            return {
                "PilImg": None,
                "code": status_code,
                "Message": f"HTTP请求错误: {str(e)}"
            }
        except Exception as e:
            return {
                "PilImg": None,
                "code": 1000,
                "Message": f"处理图像时出错: {str(e)}"
            }

    @staticmethod
    def dict_to_cookie_string(data_dict: Dict[str, Any], encode_values: bool = True) -> str:
        """
        将字典转换为 HTTP Cookie 字符串格式

        此函数将键值对字典转换为符合 HTTP Cookie 标准的字符串格式，
        支持对值进行 URL 编码以防止特殊字符问题。

        Args:
            data_dict: 要转换的字典，键值对将被转换为 cookie 格式
            encode_values: 是否对值进行 URL 编码（默认 True）

        Returns:
            符合 HTTP Cookie 标准的字符串

        """
        if not isinstance(data_dict, dict):
            raise TypeError("输入必须是字典类型")

        cookie_parts = []

        for key, value in data_dict.items():
            # 确保键和值是字符串
            key_str = str(key)
            value_str = str(value)

            # 对值进行 URL 编码（如果启用；先解码避免对已编码的 %2C 等二次编码）
            if encode_values:
                value_str = quote(unquote(value_str))

            # 添加到结果列表
            cookie_parts.append(f"{key_str}={value_str}")

        # 使用分号和空格连接所有部分
        return "; ".join(cookie_parts)

    @staticmethod
    def parse_cookie(
            cookie_str: str,
            decode_url: bool = True,
            strip_quotes: bool = True,
            filter_empty: bool = True
    ) -> Dict[str, str]:
        """
        解析 Cookie 字符串为字典格式，支持多种 Cookie 格式。

        此函数能够处理各种来源的 Cookie 字符串，提供灵活的解析选项。

        Args:
            cookie_str: 要解析的 Cookie 字符串
            decode_url: 是否对值进行 URL 解码（默认 True）
            strip_quotes: 是否去除值两端的引号（默认 True）
            filter_empty: 是否过滤空值（默认 True）

        Returns:
            解析后的字典，键值均为字符串类型

        Raises:
            TypeError: 当输入不是字符串时抛出
            ValueError: 当输入为空或只包含空白字符时抛出
        """
        if not isinstance(cookie_str, str):
            raise TypeError("输入必须是字符串类型")

        # 去除首尾空白字符
        cookie_str = cookie_str.strip()
        if not cookie_str:
            raise ValueError("输入字符串不能为空或只包含空白字符")

        cookie_dict = {}

        # 分割 Cookie 字符串
        for pair in cookie_str.split(';'):
            pair = pair.strip()
            if not pair:
                continue

            # 检查并分割第一个等号
            if '=' not in pair:
                continue  # 跳过没有等号的无效条目

            parts = pair.split('=', 1)
            key = parts[0].strip()
            value = parts[1].strip() if len(parts) > 1 else ""

            # 跳过空键
            if not key:
                continue

            # 处理带引号的值
            if strip_quotes and len(value) >= 2 and value.startswith('"') and value.endswith('"'):
                value = value[1:-1]

            # 执行 URL 解码（如果启用）
            if decode_url:
                try:
                    value = urllib.parse.unquote(value)
                except Exception:
                    pass  # 解码失败保留原始值

            # 过滤空值（如果启用）
            if filter_empty and not value:
                continue

            cookie_dict[key] = value

        return cookie_dict

    @staticmethod
    def str_to_module(module_name, module_str):
        """将字符串转换为模块对象"""
        # 创建一个新的模块对象
        module = types.ModuleType(module_name)

        # 执行字符串代码，将结果存储在模块的命名空间中
        exec(module_str, module.__dict__)

        return module

    @staticmethod
    def utf_8_to_url(text: str, safe: str = "/:") -> str:
        """
        将字符串编码为 URL 安全的 UTF-8 格式

        改进点:
        1. 添加安全字符参数
        2. 更清晰的函数名
        3. 更好的错误处理

        @param string: 要编码的字符串
        @param safe: 编码中保留的安全字符（默认保留/和:）
        @return: URL编码的字符串
        """
        try:
            return quote(text, safe=safe, encoding='utf-8')
        except Exception:
            # 编码失败时返回原始字符串
            return text

    @staticmethod
    def url2dict(url: str, decode: bool = True,
                 handle_multiple: bool = True) -> Dict[str, Union[str, int, float, bool, None, List[Any]]]:
        """
        将 URL 参数解析为字典，支持复杂参数处理

        功能特点：
        1. 自动处理 URL 编码参数
        2. 支持多值参数（保留所有值）
        3. 处理空值和缺失值
        4. 支持 URL 片段(#)和完整 URL
        5. 自动类型转换尝试
        6. 查询参数优先级高于片段参数

        Args:
            url: 包含查询参数的 URL 字符串
            decode: 是否自动 URL 解码参数值（默认 True）
            handle_multiple: 是否保留多值参数的所有值（默认 True）

        Returns:
            解析后的参数字典，单值参数为基本类型，多值参数为列表

        Examples:
            >>> Tools.url2dict("https://example.com?name=John&age=30&lang=Python&lang=Java")
            {'name': 'John', 'age': 30, 'lang': ['Python', 'Java']}

            >>> Tools.url2dict("search?q=hello%20world&safe=on&price=")
            {'q': 'hello world', 'safe': True, 'price': None}
        """

        # 内部辅助函数
        def _convert_types(value: str) -> Union[str, int, float, bool, None]:
            """尝试将字符串值转换为合适的类型（修复类型转换顺序）"""
            if value == '':
                return None

            # 先尝试数字转换（避免数字被误转为布尔值）
            if value.isdigit():
                try:
                    return int(value)
                except (ValueError, TypeError):
                    pass

            if '.' in value or 'e' in value.lower():
                try:
                    return float(value)
                except (ValueError, TypeError):
                    pass

            if value.endswith('%') and value[:-1].replace('.', '', 1).isdigit():
                try:
                    return float(value[:-1]) / 100.0
                except (ValueError, TypeError):
                    pass

            # 最后尝试布尔值
            if value.lower() in {'true', 'yes', 'on', '1'}:
                return True
            if value.lower() in {'false', 'no', 'off', '0'}:
                return False

            return value

        def _fallback_parse(query_str: str) -> Dict[str, Any]:
            """手动解析回退方案"""
            result = {}
            if not query_str:
                return result

            pairs = [p for p in query_str.split('&') if p]

            for pair in pairs:
                parts = pair.split('=', 1)
                key = parts[0]
                value = parts[1] if len(parts) > 1 else ''

                key = unquote(key) if decode else key
                value_str = unquote(value) if decode else value
                converted_value = _convert_types(value_str)

                if handle_multiple and key in result:
                    existing = result[key]
                    if isinstance(existing, list):
                        existing.append(converted_value)
                    else:
                        result[key] = [existing, converted_value]
                else:
                    result[key] = converted_value

            return result

        def _parse_query_string(query_str: str) -> Dict[str, Any]:
            """解析查询字符串为字典"""
            if not query_str:
                return {}

            try:
                params_dict = parse_qs(query_str, keep_blank_values=True)
            except Exception:
                return _fallback_parse(query_str)

            result = {}
            for key, values in params_dict.items():
                clean_key = unquote(key) if decode else key

                if handle_multiple and len(values) > 1:
                    converted_values = [_convert_types(unquote(v) if decode else v) for v in values]
                    result[clean_key] = converted_values
                else:
                    value = values[0] if values else ''
                    clean_value = unquote(value) if decode else value
                    result[clean_key] = _convert_types(clean_value)

            return result

        # 主函数逻辑开始
        if not url or not isinstance(url, str):
            return {}

        parsed = urlparse(url)
        query_str = parsed.query
        fragment_str = parsed.fragment

        # 处理片段中的参数
        frag_query_str = None
        if fragment_str:
            if '?' in fragment_str:
                _, frag_query = fragment_str.split('?', 1)
                frag_query_str = frag_query
            elif '=' in fragment_str:
                frag_query_str = fragment_str

        # 分别解析查询参数和片段参数
        query_dict = _parse_query_string(query_str)
        frag_dict = _parse_query_string(frag_query_str) if frag_query_str else {}

        # 合并参数：查询参数优先于片段参数
        result = {}
        result.update(frag_dict)
        result.update(query_dict)

        return result

    @staticmethod
    def qr_text8pil_img(qr_str: str, border: int = 2, error_correction: Literal[0, 1, 2, 3] = 1,
                        invert: bool = False) -> Dict[str, Union[str, Image.Image]]:
        """
        字符串转二维码（返回包含 PIL 图像对象的字典）
        Args:
            qr_str: 二维码文本（必须是有效的非空字符串）
            border: 边框大小（必须是非负整数，默认2）
            error_correction: 纠错级别（默认L）
                - ERROR_CORRECT_L: 1
                - ERROR_CORRECT_M: 0
                - ERROR_CORRECT_Q: 3
                - ERROR_CORRECT_H: 2
            invert: 是否反转颜色（默认False）
        Returns:
            Dict: 包含以下键的字典
                - str: ASCII 字符串形式的二维码
                - img: PIL.Image 对象（二维码图像）
        Raises:
            ValueError: 输入参数不合法时抛出
        """
        # 验证输入参数
        if not isinstance(qr_str, str) or not qr_str:
            raise ValueError("qr_str 必须是有效的非空字符串")
        if not isinstance(border, int) or border < 0:
            raise ValueError("border 必须是非负整数")

        # 创建 QRCode 对象
        qr = qrcode.main.QRCode(
            version=1,
            box_size=10,
            border=border,
            error_correction=error_correction,
        )

        # 添加数据并生成二维码
        qr.add_data(qr_str)
        qr.make(fit=True)

        # 生成二维码图像
        img = qr.make_image()

        # 创建内存缓冲区用于ASCII输出（直接传入 out=output，不篡改全局 sys.stdout）
        output = io.StringIO()
        qr.print_ascii(out=output, tty=False, invert=invert)
        output_str = output.getvalue()

        # 处理颜色反转
        if invert:
            # 将二维码图像转换为RGBA模式以便正确处理反转
            if img.mode == '1':
                img = img.convert('L')
            img = ImageOps.invert(img)

        return {"str": output_str, "img": img}

    @staticmethod
    def pil_image2central_proportion_cutting(pil_image: Image.Image,
                                             target_width2height_ratio: float) -> Optional[Image.Image]:
        """
        对图像进行中心比例裁切，保持目标宽高比
        Args:
            pil_image: 要处理的 PIL 图像对象
            target_width2height_ratio: 目标宽高比（宽度/高度的比值）
                示例：
                - 16:9 → 16/9 ≈ 1.778
                - 1:1 → 1.0
                - 4:3 → 1.333
        Returns:
            Image.Image: 裁切后的新图像对象，如果裁切失败返回 None
        Raises:
            TypeError: 输入不是有效的 PIL 图像对象
            ValueError: 目标比例不是正数或裁切尺寸无效
        """
        # 参数验证
        if not isinstance(pil_image, Image.Image):
            raise TypeError("输入必须是有效的 PIL.Image.Image 对象")

        if target_width2height_ratio <= 0:
            raise ValueError("目标比例必须是正数")

        # 获取原始尺寸
        original_width, original_height = pil_image.size
        original_ratio = original_width / original_height

        try:
            # 计算裁切区域
            if original_ratio > target_width2height_ratio:
                # 过宽：固定高度，计算宽度
                crop_height = original_height
                crop_width = int(round(crop_height * target_width2height_ratio))
            else:
                # 过高：固定宽度，计算高度
                crop_width = original_width
                crop_height = int(round(crop_width / target_width2height_ratio))

            # 验证裁切尺寸
            if crop_width <= 0 or crop_height <= 0:
                raise ValueError("计算出的裁切尺寸无效")
            if crop_width > original_width or crop_height > original_height:
                raise ValueError("原始图片尺寸不足以完成裁切")

            # 计算裁切坐标
            left = (original_width - crop_width) // 2
            top = (original_height - crop_height) // 2
            right = left + crop_width
            bottom = top + crop_height

            return pil_image.crop((left, top, right, bottom))

        except ValueError as e:
            raise ValueError(f"裁切失败: {str(e)}")
        except Exception as e:
            raise ValueError(f"未知错误: {str(e)}")

    @staticmethod
    def pil_image2zooming(
            pil_image: Image.Image,
            zooming_quality: Literal[1, 2, 3, 4],
            target_width: Optional[int] = None,  # Optional[int] 可以简写为 int | None(3.9中为Union[int, None])
            scale_factor: Optional[int] = None  # Optional[int] 可以简写为 int | None(3.9中为Union[int, None])
    ) -> Image.Image:
        """
        对 PIL 图像进行缩放操作，支持指定目标宽度或缩小倍数

        Args:
            pil_image: 要缩放的 PIL 图像对象
            zooming_quality: 缩放质量等级 (1-4)
                1 = 最近邻 (速度快质量低)
                2 = 双线性 (平衡模式)
                3 = 双三次 (高质量放大)
                4 = Lanczos (最高质量)
            target_width: 目标宽度（与 scale_factor 二选一）
            scale_factor: 缩小倍数（与 target_width 二选一）

        Returns:
            Dict: 包含两种缩放结果的字典
                widthZoomingPIL_Image: 按宽度缩放的结果图像（如参数有效）
                timesZoomingPIL_Image: 按比例缩放的结果图像（如参数有效）

        Raises:
            ValueError: 参数不符合要求时抛出
            TypeError: 输入图像类型错误时抛出
        """
        # 参数验证
        if not isinstance(pil_image, Image.Image):
            raise TypeError("输入必须是 PIL.Image.Image 对象")
        if zooming_quality not in (1, 2, 3, 4):
            raise ValueError("缩放质量等级必须是 1-4 的整数")
        if not (False if bool(target_width) == bool(scale_factor) else True):
            raise ValueError("正确使用参数 target_width 或 scale_factor")
        # 选择重采样滤波器
        resampling_filter4zooming_quality = {
            1: Image.Resampling.NEAREST,
            2: Image.Resampling.BILINEAR,
            3: Image.Resampling.BICUBIC,
            4: Image.Resampling.LANCZOS,
        }
        resampling_filter = resampling_filter4zooming_quality[zooming_quality]
        # """
        # 滤波器名称	        质量	速度	适用场景
        # Image.NEAREST	    低	最快	像素艺术/保留原始像素值
        # Image.BILINEAR	中	较快	通用缩放（默认选项）
        # Image.BICUBIC	    高	较慢	高质量放大
        # Image.LANCZOS	    最高	最慢	超高精度缩放（推荐选项）
        # """
        original_width, original_height = pil_image.size
        width_height_ratio = original_width / original_height
        new_width = None
        if target_width:
            if target_width > original_width:
                raise ValueError("目标宽度必须小于原宽度")
            new_width = target_width
        elif scale_factor:
            if scale_factor <= 1:
                raise ValueError("比例因子必须大于1")
            if scale_factor >= original_height:
                raise ValueError("比例因子必须小于原高度")
            new_width = original_width / scale_factor
        new_height = new_width / width_height_ratio
        zooming_pil_image = pil_image.resize((round(new_width), round(new_height)), resampling_filter)
        return zooming_pil_image

    @staticmethod
    def pil_image2binary(
            pil_image: Image.Image,
            img_format: Literal["PNG", "JPEG"],
            compress_level: Literal[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
    ) -> bytes:
        """
        将 PIL 图像对象转换为指定格式的二进制数据

        Args:
            pil_image: PIL 图像对象
            img_format: 输出图像格式
                "PNG" - 使用无损压缩
                "JPEG" - 使用有损压缩
            compress_level: 压缩等级 (不同格式有不同表现)
                对于 PNG: 压缩级别 0-9 (0=无压缩，9=最大压缩)
                对于 JPEG: 质量等级 5-95 (自动映射压缩级别到质量参数)

        Returns:
            bytes: 图像二进制数据

        Raises:
            ValueError: 参数不合法时抛出
            OSError: 图像保存失败时抛出
        """
        # 参数验证
        if not isinstance(pil_image, Image.Image):
            raise ValueError("输入必须是有效的 PIL.Image.Image 对象")
        if img_format not in ("PNG", "JPEG"):
            raise ValueError(f"不支持的图像格式: {img_format}，只支持 PNG/JPEG")
        if compress_level not in (0, 1, 2, 3, 4, 5, 6, 7, 8, 9):
            raise ValueError(f"不支持的压缩级别: {compress_level}，只支持 0～9")
        # 准备保存参数
        save_kwargs = {}
        if img_format == "PNG":
            save_kwargs = {
                "format": "PNG",
                "compress_level": compress_level  # 将压缩级别映射到质量参数 (0=最高压缩，9=最高质量)
            }
        if img_format == "JPEG":
            quality = 95 - (compress_level * 10)
            quality = max(5, min(95, quality))  # 确保在有效范围内
            # 转换图像模式为 RGB
            if pil_image.mode != "RGB":
                pil_image = pil_image.convert("RGB")
            save_kwargs = {
                "format": "JPEG",
                "quality": quality,
                "subsampling": 0 if quality >= 90 else 1  # 高质量使用全采样
            }
        # 执行转换
        buffer = io.BytesIO()
        try:
            pil_image.save(buffer, **save_kwargs)
        except Exception as e:
            raise OSError(f"图像保存失败: {str(e)}") from e
        image_bytes = buffer.getvalue()  # 转换为字节流
        return image_bytes

    @staticmethod
    def list_files_by_extension(path: str, extensions: Optional[Set[str]] = None) -> List[str]:
        """
        列出指定路径下具有特定扩展名的文件

        Args:
            path: 要搜索的目录路径
            extensions: 文件扩展名集合，如果不提供则返回所有文件

        Returns:
            list: 符合条件的文件名列表
        """
        path_obj = Path(path)

        # 确保路径存在且是目录
        if not path_obj.exists():
            raise FileNotFoundError(f"路径不存在: {path}")

        if not path_obj.is_dir():
            raise NotADirectoryError(f"路径不是目录: {path}")

        # 使用列表推导式筛选文件
        if extensions is None:
            # 如果没有指定扩展名，返回所有文件
            files = [file.name for file in path_obj.iterdir() if file.is_file()]
        else:
            # 筛选指定扩展名的文件
            files = [file.name for file in path_obj.iterdir()
                     if file.is_file() and file.suffix.lower() in extensions]

        return files


class DanmuProtoDecoder:
    _online_rank_v3_mod = None
    _interact_word_v2_mod = None
    _mod_lock = threading.Lock()

    online_rank_v3_pb2 = """
from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import runtime_version as _runtime_version
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder
_runtime_version.ValidateProtobufRuntimeVersion(
    _runtime_version.Domain.PUBLIC,
    6,
    32,
    1,
    '',
    'bilibili/live/decode_online_rank_v3/v1.proto'
)
# @@protoc_insertion_point(imports)

_sym_db = _symbol_database.Default()




DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(b'\\n,bilibili/live/decode_online_rank_v3/v1.proto\\x12\\x17\\x62ilibili.live.rankdb.v1\\")\\n\\x0b\\x41\\x63\\x63ountInfo\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\"\\x9a\\x02\\n\\x04\\x42\\x61se\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\x12\\x12\\n\\nname_color\\x18\\x03 \\x01(\\x05\\x12\\x12\\n\\nis_mystery\\x18\\x04 \\x01(\\x08\\x12=\\n\\x0erisk_ctrl_info\\x18\\x05 \\x01(\\x0b\\x32%.bilibili.live.rankdb.v1.RiskCtrlInfo\\x12\\x39\\n\\x0borigin_info\\x18\\x06 \\x01(\\x0b\\x32$.bilibili.live.rankdb.v1.AccountInfo\\x12<\\n\\rofficial_info\\x18\\x07 \\x01(\\x0b\\x32%.bilibili.live.rankdb.v1.OfficialInfo\\x12\\x16\\n\\x0ename_color_str\\x18\\x08 \\x01(\\t\\"\\xb2\\x01\\n\\nBaseOption\\x12\\x14\\n\\x0cneed_mystery\\x18\\x01 \\x01(\\x08\\x12\\x34\\n\\trisk_ctrl\\x18\\x02 \\x01(\\x0b\\x32!.bilibili.live.rankdb.v1.RiskCtrl\\x12=\\n\\x0eroom_anon_ctrl\\x18\\x03 \\x01(\\x0b\\x32%.bilibili.live.rankdb.v1.RoomAnonCtrl\\x12\\x19\\n\\x11risk_ctrl_handles\\x18\\x04 \\x03(\\x05\\"+\\n\\x05Guard\\x12\\r\\n\\x05level\\x18\\x01 \\x01(\\x03\\x12\\x13\\n\\x0b\\x65xpired_str\\x18\\x02 \\x01(\\t\\"&\\n\\x0bGuardLeader\\x12\\x17\\n\\x0fis_guard_leader\\x18\\x01 \\x01(\\x08\\"2\\n\\x11GuardLeaderOption\\x12\\x0c\\n\\x04ruid\\x18\\x01 \\x01(\\x03\\x12\\x0f\\n\\x07room_id\\x18\\x02 \\x01(\\x03\\"K\\n\\x0bGuardOption\\x12\\x0c\\n\\x04ruid\\x18\\x01 \\x01(\\x03\\x12\\x17\\n\\x0fuse_local_cache\\x18\\x02 \\x01(\\x08\\x12\\x15\\n\\rstrong_depend\\x18\\x03 \\x01(\\x08\\"\\xce\\x03\\n\\x05Medal\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\r\\n\\x05level\\x18\\x02 \\x01(\\x03\\x12\\x13\\n\\x0b\\x63olor_start\\x18\\x03 \\x01(\\x03\\x12\\x11\\n\\tcolor_end\\x18\\x04 \\x01(\\x03\\x12\\x14\\n\\x0c\\x63olor_border\\x18\\x05 \\x01(\\x03\\x12\\r\\n\\x05\\x63olor\\x18\\x06 \\x01(\\x03\\x12\\n\\n\\x02id\\x18\\x07 \\x01(\\x03\\x12\\x33\\n\\x03typ\\x18\\x08 \\x01(\\x0e\\x32&.bilibili.live.rankdb.v1.HaveMedalType\\x12\\x10\\n\\x08is_light\\x18\\t \\x01(\\x03\\x12\\x0c\\n\\x04ruid\\x18\\n \\x01(\\x03\\x12\\x13\\n\\x0bguard_level\\x18\\x0b \\x01(\\x03\\x12\\r\\n\\x05score\\x18\\x0c \\x01(\\x03\\x12\\x12\\n\\nguard_icon\\x18\\r \\x01(\\t\\x12\\x12\\n\\nhonor_icon\\x18\\x0e \\x01(\\t\\x12\\x1c\\n\\x14v2_medal_color_start\\x18\\x0f \\x01(\\t\\x12\\x1a\\n\\x12v2_medal_color_end\\x18\\x10 \\x01(\\t\\x12\\x1d\\n\\x15v2_medal_color_border\\x18\\x11 \\x01(\\t\\x12\\x1b\\n\\x13v2_medal_color_text\\x18\\x12 \\x01(\\t\\x12\\x1c\\n\\x14v2_medal_color_level\\x18\\x13 \\x01(\\t\\x12\\x1a\\n\\x12user_receive_count\\x18\\x14 \\x01(\\x03\\"\\x8b\\x01\\n\\x0bMedalOption\\x12/\\n\\x03typ\\x18\\x01 \\x01(\\x0e\\x32\\".bilibili.live.rankdb.v1.MedalType\\x12\\x0c\\n\\x04ruid\\x18\\x02 \\x01(\\x03\\x12\\x12\\n\\nneed_guard\\x18\\x03 \\x01(\\x08\\x12\\x15\\n\\rstrong_depend\\x18\\x04 \\x01(\\x08\\x12\\x12\\n\\nneed_group\\x18\\x05 \\x01(\\x08\\"G\\n\\x0cOfficialInfo\\x12\\x0c\\n\\x04role\\x18\\x01 \\x01(\\x03\\x12\\r\\n\\x05title\\x18\\x02 \\x01(\\t\\x12\\x0c\\n\\x04\\x64\\x65sc\\x18\\x03 \\x01(\\t\\x12\\x0c\\n\\x04type\\x18\\x04 \\x01(\\x03\\"T\\n\\x08RiskCtrl\\x12\\x0f\\n\\x07room_id\\x18\\x01 \\x01(\\x03\\x12\\x37\\n\\x06policy\\x18\\x02 \\x01(\\x0e\\x32\\'.bilibili.live.rankdb.v1.RiskPolicyEnum\\"*\\n\\x0cRiskCtrlInfo\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\"G\\n\\x0cRoomAnonCtrl\\x12\\x37\\n\\x04type\\x18\\x01 \\x01(\\x0e\\x32).bilibili.live.rankdb.v1.RoomAnonTypeEnum\\"7\\n\\x05Title\\x12\\x18\\n\\x10old_title_css_id\\x18\\x01 \\x01(\\t\\x12\\x14\\n\\x0ctitle_css_id\\x18\\x02 \\x01(\\t\\"5\\n\\x0bTitleOption\\x12\\x0f\\n\\x07room_id\\x18\\x01 \\x01(\\x03\\x12\\x15\\n\\rstrong_depend\\x18\\x02 \\x01(\\x08\\".\\n\\rUserHeadFrame\\x12\\n\\n\\x02id\\x18\\x01 \\x01(\\x03\\x12\\x11\\n\\tframe_img\\x18\\x02 \\x01(\\t\\"\\xfb\\x02\\n\\x08UserInfo\\x12\\x0b\\n\\x03uid\\x18\\x01 \\x01(\\x03\\x12+\\n\\x04\\x62\\x61se\\x18\\x02 \\x01(\\x0b\\x32\\x1d.bilibili.live.rankdb.v1.Base\\x12-\\n\\x05medal\\x18\\x03 \\x01(\\x0b\\x32\\x1e.bilibili.live.rankdb.v1.Medal\\x12/\\n\\x06wealth\\x18\\x04 \\x01(\\x0b\\x32\\x1f.bilibili.live.rankdb.v1.Wealth\\x12-\\n\\x05title\\x18\\x05 \\x01(\\x0b\\x32\\x1e.bilibili.live.rankdb.v1.Title\\x12-\\n\\x05guard\\x18\\x06 \\x01(\\x0b\\x32\\x1e.bilibili.live.rankdb.v1.Guard\\x12;\\n\\x0buhead_frame\\x18\\x07 \\x01(\\x0b\\x32&.bilibili.live.rankdb.v1.UserHeadFrame\\x12:\\n\\x0cguard_leader\\x18\\x08 \\x01(\\x0b\\x32$.bilibili.live.rankdb.v1.GuardLeader\\",\\n\\x06Wealth\\x12\\r\\n\\x05level\\x18\\x01 \\x01(\\x03\\x12\\x13\\n\\x0b\\x64m_icon_key\\x18\\x02 \\x01(\\t\\"U\\n\\x0cWealthOption\\x12\\x0e\\n\\x06roomid\\x18\\x01 \\x01(\\x03\\x12\\x10\\n\\x08view_uid\\x18\\x02 \\x01(\\x03\\x12\\x0c\\n\\x04ruid\\x18\\x03 \\x01(\\x03\\x12\\x15\\n\\rstrong_depend\\x18\\x04 \\x01(\\x08\\"\\x86\\x03\\n\\x11GoldRankBroadcast\\x12\\x11\\n\\trank_type\\x18\\x01 \\x01(\\t\\x12M\\n\\x04list\\x18\\x02 \\x03(\\x0b\\x32?.bilibili.live.rankdb.v1.GoldRankBroadcast.GoldRankBrodcastItem\\x12T\\n\\x0bonline_list\\x18\\x03 \\x03(\\x0b\\x32?.bilibili.live.rankdb.v1.GoldRankBroadcast.GoldRankBrodcastItem\\x1a\\xb8\\x01\\n\\x14GoldRankBrodcastItem\\x12\\x0b\\n\\x03uid\\x18\\x01 \\x01(\\x03\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\x12\\r\\n\\x05score\\x18\\x03 \\x01(\\t\\x12\\r\\n\\x05uname\\x18\\x04 \\x01(\\t\\x12\\x0c\\n\\x04rank\\x18\\x05 \\x01(\\x03\\x12\\x13\\n\\x0bguard_level\\x18\\x06 \\x01(\\x03\\x12\\x12\\n\\nis_mystery\\x18\\x07 \\x01(\\x08\\x12\\x30\\n\\x05uinfo\\x18\\x08 \\x01(\\x0b\\x32!.bilibili.live.rankdb.v1.UserInfo*2\\n\\rHaveMedalType\\x12\\x10\\n\\x0cMedal_Common\\x10\\x00\\x12\\x0f\\n\\x0bMedal_Group\\x10\\x01*+\\n\\tMedalType\\x12\\x0e\\n\\nMedal_Wear\\x10\\x00\\x12\\x0e\\n\\nMedal_Spec\\x10\\x01*X\\n\\x0eRiskPolicyEnum\\x12\\r\\n\\tRP_NORMAL\\x10\\x00\\x12\\r\\n\\tRP_POLICY\\x10\\x01\\x12\\x0e\\n\\nRP_SILENCE\\x10\\x02\\x12\\n\\n\\x06RP_CNY\\x10\\x03\\x12\\x0c\\n\\x08RP_BIGEV\\x10\\x04*3\\n\\x10RoomAnonTypeEnum\\x12\\n\\n\\x06RA_ALL\\x10\\x00\\x12\\x13\\n\\x0fRA_With_Subject\\x10\\x01\\x62\\x06proto3')

_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, 'bilibili.live.decode_online_rank_v3.v1_pb2', _globals)
if not _descriptor._USE_C_DESCRIPTORS:
  DESCRIPTOR._loaded_options = None
  _globals['_HAVEMEDALTYPE']._serialized_start=2747
  _globals['_HAVEMEDALTYPE']._serialized_end=2797
  _globals['_MEDALTYPE']._serialized_start=2799
  _globals['_MEDALTYPE']._serialized_end=2842
  _globals['_RISKPOLICYENUM']._serialized_start=2844
  _globals['_RISKPOLICYENUM']._serialized_end=2932
  _globals['_ROOMANONTYPEENUM']._serialized_start=2934
  _globals['_ROOMANONTYPEENUM']._serialized_end=2985
  _globals['_ACCOUNTINFO']._serialized_start=73
  _globals['_ACCOUNTINFO']._serialized_end=114
  _globals['_BASE']._serialized_start=117
  _globals['_BASE']._serialized_end=399
  _globals['_BASEOPTION']._serialized_start=402
  _globals['_BASEOPTION']._serialized_end=580
  _globals['_GUARD']._serialized_start=582
  _globals['_GUARD']._serialized_end=625
  _globals['_GUARDLEADER']._serialized_start=627
  _globals['_GUARDLEADER']._serialized_end=665
  _globals['_GUARDLEADEROPTION']._serialized_start=667
  _globals['_GUARDLEADEROPTION']._serialized_end=717
  _globals['_GUARDOPTION']._serialized_start=719
  _globals['_GUARDOPTION']._serialized_end=794
  _globals['_MEDAL']._serialized_start=797
  _globals['_MEDAL']._serialized_end=1259
  _globals['_MEDALOPTION']._serialized_start=1262
  _globals['_MEDALOPTION']._serialized_end=1401
  _globals['_OFFICIALINFO']._serialized_start=1403
  _globals['_OFFICIALINFO']._serialized_end=1474
  _globals['_RISKCTRL']._serialized_start=1476
  _globals['_RISKCTRL']._serialized_end=1560
  _globals['_RISKCTRLINFO']._serialized_start=1562
  _globals['_RISKCTRLINFO']._serialized_end=1604
  _globals['_ROOMANONCTRL']._serialized_start=1606
  _globals['_ROOMANONCTRL']._serialized_end=1677
  _globals['_TITLE']._serialized_start=1679
  _globals['_TITLE']._serialized_end=1734
  _globals['_TITLEOPTION']._serialized_start=1736
  _globals['_TITLEOPTION']._serialized_end=1789
  _globals['_USERHEADFRAME']._serialized_start=1791
  _globals['_USERHEADFRAME']._serialized_end=1837
  _globals['_USERINFO']._serialized_start=1840
  _globals['_USERINFO']._serialized_end=2219
  _globals['_WEALTH']._serialized_start=2221
  _globals['_WEALTH']._serialized_end=2265
  _globals['_WEALTHOPTION']._serialized_start=2267
  _globals['_WEALTHOPTION']._serialized_end=2352
  _globals['_GOLDRANKBROADCAST']._serialized_start=2355
  _globals['_GOLDRANKBROADCAST']._serialized_end=2745
  _globals['_GOLDRANKBROADCAST_GOLDRANKBRODCASTITEM']._serialized_start=2561
  _globals['_GOLDRANKBROADCAST_GOLDRANKBRODCASTITEM']._serialized_end=2745
# @@protoc_insertion_point(module_scope)
"""
    interact_word_v2_pb2 = """
from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import runtime_version as _runtime_version
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder
_runtime_version.ValidateProtobufRuntimeVersion(
    _runtime_version.Domain.PUBLIC,
    6,
    32,
    1,
    '',
    'bilibili/live/decode_interact_word_v2/v1.proto'
)
# @@protoc_insertion_point(imports)

_sym_db = _symbol_database.Default()




DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(b'\\n.bilibili/live/decode_interact_word_v2/v1.proto\\x12(bilibili.live.decode_interact_word_v2.v1\\"E\\n\\x0fGroupMedalBrief\\x12\\x10\\n\\x08medal_id\\x18\\x01 \\x01(\\x03\\x12\\x0c\\n\\x04name\\x18\\x02 \\x01(\\t\\x12\\x12\\n\\nis_lighted\\x18\\x03 \\x01(\\x03\\")\\n\\x0b\\x41\\x63\\x63ountInfo\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\"\\xcd\\x02\\n\\x04\\x42\\x61se\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\x12\\x12\\n\\nname_color\\x18\\x03 \\x01(\\x05\\x12\\x12\\n\\nis_mystery\\x18\\x04 \\x01(\\x08\\x12N\\n\\x0erisk_ctrl_info\\x18\\x05 \\x01(\\x0b\\x32\\x36.bilibili.live.decode_interact_word_v2.v1.RiskCtrlInfo\\x12J\\n\\x0borigin_info\\x18\\x06 \\x01(\\x0b\\x32\\x35.bilibili.live.decode_interact_word_v2.v1.AccountInfo\\x12M\\n\\rofficial_info\\x18\\x07 \\x01(\\x0b\\x32\\x36.bilibili.live.decode_interact_word_v2.v1.OfficialInfo\\x12\\x16\\n\\x0ename_color_str\\x18\\x08 \\x01(\\t\\"\\xd4\\x01\\n\\nBaseOption\\x12\\x14\\n\\x0cneed_mystery\\x18\\x01 \\x01(\\x08\\x12\\x45\\n\\trisk_ctrl\\x18\\x02 \\x01(\\x0b\\x32\\x32.bilibili.live.decode_interact_word_v2.v1.RiskCtrl\\x12N\\n\\x0eroom_anon_ctrl\\x18\\x03 \\x01(\\x0b\\x32\\x36.bilibili.live.decode_interact_word_v2.v1.RoomAnonCtrl\\x12\\x19\\n\\x11risk_ctrl_handles\\x18\\x04 \\x03(\\x05\\"+\\n\\x05Guard\\x12\\r\\n\\x05level\\x18\\x01 \\x01(\\x03\\x12\\x13\\n\\x0b\\x65xpired_str\\x18\\x02 \\x01(\\t\\"&\\n\\x0bGuardLeader\\x12\\x17\\n\\x0fis_guard_leader\\x18\\x01 \\x01(\\x08\\"2\\n\\x11GuardLeaderOption\\x12\\x0c\\n\\x04ruid\\x18\\x01 \\x01(\\x03\\x12\\x0f\\n\\x07room_id\\x18\\x02 \\x01(\\x03\\"K\\n\\x0bGuardOption\\x12\\x0c\\n\\x04ruid\\x18\\x01 \\x01(\\x03\\x12\\x17\\n\\x0fuse_local_cache\\x18\\x02 \\x01(\\x08\\x12\\x15\\n\\rstrong_depend\\x18\\x03 \\x01(\\x08\\"\\xdf\\x03\\n\\x05Medal\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\r\\n\\x05level\\x18\\x02 \\x01(\\x03\\x12\\x13\\n\\x0b\\x63olor_start\\x18\\x03 \\x01(\\x03\\x12\\x11\\n\\tcolor_end\\x18\\x04 \\x01(\\x03\\x12\\x14\\n\\x0c\\x63olor_border\\x18\\x05 \\x01(\\x03\\x12\\r\\n\\x05\\x63olor\\x18\\x06 \\x01(\\x03\\x12\\n\\n\\x02id\\x18\\x07 \\x01(\\x03\\x12\\x44\\n\\x03typ\\x18\\x08 \\x01(\\x0e\\x32\\x37.bilibili.live.decode_interact_word_v2.v1.HaveMedalType\\x12\\x10\\n\\x08is_light\\x18\\t \\x01(\\x03\\x12\\x0c\\n\\x04ruid\\x18\\n \\x01(\\x03\\x12\\x13\\n\\x0bguard_level\\x18\\x0b \\x01(\\x03\\x12\\r\\n\\x05score\\x18\\x0c \\x01(\\x03\\x12\\x12\\n\\nguard_icon\\x18\\r \\x01(\\t\\x12\\x12\\n\\nhonor_icon\\x18\\x0e \\x01(\\t\\x12\\x1c\\n\\x14v2_medal_color_start\\x18\\x0f \\x01(\\t\\x12\\x1a\\n\\x12v2_medal_color_end\\x18\\x10 \\x01(\\t\\x12\\x1d\\n\\x15v2_medal_color_border\\x18\\x11 \\x01(\\t\\x12\\x1b\\n\\x13v2_medal_color_text\\x18\\x12 \\x01(\\t\\x12\\x1c\\n\\x14v2_medal_color_level\\x18\\x13 \\x01(\\t\\x12\\x1a\\n\\x12user_receive_count\\x18\\x14 \\x01(\\x03\\"\\x9c\\x01\\n\\x0bMedalOption\\x12@\\n\\x03typ\\x18\\x01 \\x01(\\x0e\\x32\\x33.bilibili.live.decode_interact_word_v2.v1.MedalType\\x12\\x0c\\n\\x04ruid\\x18\\x02 \\x01(\\x03\\x12\\x12\\n\\nneed_guard\\x18\\x03 \\x01(\\x08\\x12\\x15\\n\\rstrong_depend\\x18\\x04 \\x01(\\x08\\x12\\x12\\n\\nneed_group\\x18\\x05 \\x01(\\x08\\"G\\n\\x0cOfficialInfo\\x12\\x0c\\n\\x04role\\x18\\x01 \\x01(\\x03\\x12\\r\\n\\x05title\\x18\\x02 \\x01(\\t\\x12\\x0c\\n\\x04\\x64\\x65sc\\x18\\x03 \\x01(\\t\\x12\\x0c\\n\\x04type\\x18\\x04 \\x01(\\x03\\"e\\n\\x08RiskCtrl\\x12\\x0f\\n\\x07room_id\\x18\\x01 \\x01(\\x03\\x12H\\n\\x06policy\\x18\\x02 \\x01(\\x0e\\x32\\x38.bilibili.live.decode_interact_word_v2.v1.RiskPolicyEnum\\"*\\n\\x0cRiskCtrlInfo\\x12\\x0c\\n\\x04name\\x18\\x01 \\x01(\\t\\x12\\x0c\\n\\x04\\x66\\x61\\x63\\x65\\x18\\x02 \\x01(\\t\\"X\\n\\x0cRoomAnonCtrl\\x12H\\n\\x04type\\x18\\x01 \\x01(\\x0e\\x32:.bilibili.live.decode_interact_word_v2.v1.RoomAnonTypeEnum\\"7\\n\\x05Title\\x12\\x18\\n\\x10old_title_css_id\\x18\\x01 \\x01(\\t\\x12\\x14\\n\\x0ctitle_css_id\\x18\\x02 \\x01(\\t\\"5\\n\\x0bTitleOption\\x12\\x0f\\n\\x07room_id\\x18\\x01 \\x01(\\x03\\x12\\x15\\n\\rstrong_depend\\x18\\x02 \\x01(\\x08\\".\\n\\rUserHeadFrame\\x12\\n\\n\\x02id\\x18\\x01 \\x01(\\x03\\x12\\x11\\n\\tframe_img\\x18\\x02 \\x01(\\t\\"\\xf2\\x03\\n\\x08UserInfo\\x12\\x0b\\n\\x03uid\\x18\\x01 \\x01(\\x03\\x12<\\n\\x04\\x62\\x61se\\x18\\x02 \\x01(\\x0b\\x32..bilibili.live.decode_interact_word_v2.v1.Base\\x12>\\n\\x05medal\\x18\\x03 \\x01(\\x0b\\x32/.bilibili.live.decode_interact_word_v2.v1.Medal\\x12@\\n\\x06wealth\\x18\\x04 \\x01(\\x0b\\x32\\x30.bilibili.live.decode_interact_word_v2.v1.Wealth\\x12>\\n\\x05title\\x18\\x05 \\x01(\\x0b\\x32/.bilibili.live.decode_interact_word_v2.v1.Title\\x12>\\n\\x05guard\\x18\\x06 \\x01(\\x0b\\x32/.bilibili.live.decode_interact_word_v2.v1.Guard\\x12L\\n\\x0buhead_frame\\x18\\x07 \\x01(\\x0b\\x32\\x37.bilibili.live.decode_interact_word_v2.v1.UserHeadFrame\\x12K\\n\\x0cguard_leader\\x18\\x08 \\x01(\\x0b\\x32\\x35.bilibili.live.decode_interact_word_v2.v1.GuardLeader\\",\\n\\x06Wealth\\x12\\r\\n\\x05level\\x18\\x01 \\x01(\\x03\\x12\\x13\\n\\x0b\\x64m_icon_key\\x18\\x02 \\x01(\\t\\"U\\n\\x0cWealthOption\\x12\\x0e\\n\\x06roomid\\x18\\x01 \\x01(\\x03\\x12\\x10\\n\\x08view_uid\\x18\\x02 \\x01(\\x03\\x12\\x0c\\n\\x04ruid\\x18\\x03 \\x01(\\x03\\x12\\x15\\n\\rstrong_depend\\x18\\x04 \\x01(\\x08\\"\\xc8\\n\\n\\x0cInteractWord\\x12\\x0b\\n\\x03uid\\x18\\x01 \\x01(\\x03\\x12\\r\\n\\x05uname\\x18\\x02 \\x01(\\t\\x12\\x13\\n\\x0buname_color\\x18\\x03 \\x01(\\t\\x12\\x12\\n\\nidentities\\x18\\x04 \\x03(\\x03\\x12\\x10\\n\\x08msg_type\\x18\\x05 \\x01(\\x03\\x12\\x0e\\n\\x06roomid\\x18\\x06 \\x01(\\x03\\x12\\x11\\n\\ttimestamp\\x18\\x07 \\x01(\\x03\\x12\\r\\n\\x05score\\x18\\x08 \\x01(\\x03\\x12X\\n\\nfans_medal\\x18\\t \\x01(\\x0b\\x32\\x44.bilibili.live.decode_interact_word_v2.v1.InteractWord.FansMedalInfo\\x12\\x11\\n\\tis_spread\\x18\\n \\x01(\\x03\\x12\\x13\\n\\x0bspread_info\\x18\\x0b \\x01(\\t\\x12]\\n\\x0c\\x63ontribution\\x18\\x0c \\x01(\\x0b\\x32G.bilibili.live.decode_interact_word_v2.v1.InteractWord.ContributionInfo\\x12\\x13\\n\\x0bspread_desc\\x18\\r \\x01(\\t\\x12\\x11\\n\\ttail_icon\\x18\\x0e \\x01(\\x03\\x12\\x14\\n\\x0ctrigger_time\\x18\\x0f \\x01(\\x03\\x12\\x16\\n\\x0eprivilege_type\\x18\\x10 \\x01(\\x03\\x12\\x16\\n\\x0e\\x63ore_user_type\\x18\\x11 \\x01(\\x03\\x12\\x11\\n\\ttail_text\\x18\\x12 \\x01(\\t\\x12\\x62\\n\\x0f\\x63ontribution_v2\\x18\\x13 \\x01(\\x0b\\x32I.bilibili.live.decode_interact_word_v2.v1.InteractWord.ContributionInfoV2\\x12N\\n\\x0bgroup_medal\\x18\\x14 \\x01(\\x0b\\x32\\x39.bilibili.live.decode_interact_word_v2.v1.GroupMedalBrief\\x12\\x12\\n\\nis_mystery\\x18\\x15 \\x01(\\x08\\x12\\x41\\n\\x05uinfo\\x18\\x16 \\x01(\\x0b\\x32\\x32.bilibili.live.decode_interact_word_v2.v1.UserInfo\\x12`\\n\\rrelation_tail\\x18\\x17 \\x01(\\x0b\\x32I.bilibili.live.decode_interact_word_v2.v1.InteractWord.UserAnchorRelation\\x1a!\\n\\x10\\x43ontributionInfo\\x12\\r\\n\\x05grade\\x18\\x01 \\x01(\\x03\\x1a\\x44\\n\\x12\\x43ontributionInfoV2\\x12\\r\\n\\x05grade\\x18\\x01 \\x01(\\x03\\x12\\x11\\n\\trank_type\\x18\\x02 \\x01(\\t\\x12\\x0c\\n\\x04text\\x18\\x03 \\x01(\\t\\x1a\\xa1\\x02\\n\\rFansMedalInfo\\x12\\x11\\n\\ttarget_id\\x18\\x01 \\x01(\\x03\\x12\\x13\\n\\x0bmedal_level\\x18\\x02 \\x01(\\x03\\x12\\x12\\n\\nmedal_name\\x18\\x03 \\x01(\\t\\x12\\x13\\n\\x0bmedal_color\\x18\\x04 \\x01(\\x03\\x12\\x19\\n\\x11medal_color_start\\x18\\x05 \\x01(\\x03\\x12\\x17\\n\\x0fmedal_color_end\\x18\\x06 \\x01(\\x03\\x12\\x1a\\n\\x12medal_color_border\\x18\\x07 \\x01(\\x03\\x12\\x12\\n\\nis_lighted\\x18\\x08 \\x01(\\x03\\x12\\x13\\n\\x0bguard_level\\x18\\t \\x01(\\x03\\x12\\x0f\\n\\x07special\\x18\\n \\x01(\\t\\x12\\x0f\\n\\x07icon_id\\x18\\x0b \\x01(\\x03\\x12\\x15\\n\\ranchor_roomid\\x18\\x0c \\x01(\\x03\\x12\\r\\n\\x05score\\x18\\r \\x01(\\x03\\x1aS\\n\\x12UserAnchorRelation\\x12\\x11\\n\\ttail_icon\\x18\\x01 \\x01(\\t\\x12\\x17\\n\\x0ftail_guide_text\\x18\\x02 \\x01(\\t\\x12\\x11\\n\\ttail_type\\x18\\x03 \\x01(\\x03*2\\n\\rHaveMedalType\\x12\\x10\\n\\x0cMedal_Common\\x10\\x00\\x12\\x0f\\n\\x0bMedal_Group\\x10\\x01*+\\n\\tMedalType\\x12\\x0e\\n\\nMedal_Wear\\x10\\x00\\x12\\x0e\\n\\nMedal_Spec\\x10\\x01*X\\n\\x0eRiskPolicyEnum\\x12\\r\\n\\tRP_NORMAL\\x10\\x00\\x12\\r\\n\\tRP_POLICY\\x10\\x01\\x12\\x0e\\n\\nRP_SILENCE\\x10\\x02\\x12\\n\\n\\x06RP_CNY\\x10\\x03\\x12\\x0c\\n\\x08RP_BIGEV\\x10\\x04*3\\n\\x10RoomAnonTypeEnum\\x12\\n\\n\\x06RA_ALL\\x10\\x00\\x12\\x13\\n\\x0fRA_With_Subject\\x10\\x01\\x62\\x06proto3')

_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, 'bilibili.live.decode_interact_word_v2.v1_pb2', _globals)
if not _descriptor._USE_C_DESCRIPTORS:
  DESCRIPTOR._loaded_options = None
  _globals['_HAVEMEDALTYPE']._serialized_start=4071
  _globals['_HAVEMEDALTYPE']._serialized_end=4121
  _globals['_MEDALTYPE']._serialized_start=4123
  _globals['_MEDALTYPE']._serialized_end=4166
  _globals['_RISKPOLICYENUM']._serialized_start=4168
  _globals['_RISKPOLICYENUM']._serialized_end=4256
  _globals['_ROOMANONTYPEENUM']._serialized_start=4258
  _globals['_ROOMANONTYPEENUM']._serialized_end=4309
  _globals['_GROUPMEDALBRIEF']._serialized_start=92
  _globals['_GROUPMEDALBRIEF']._serialized_end=161
  _globals['_ACCOUNTINFO']._serialized_start=163
  _globals['_ACCOUNTINFO']._serialized_end=204
  _globals['_BASE']._serialized_start=207
  _globals['_BASE']._serialized_end=540
  _globals['_BASEOPTION']._serialized_start=543
  _globals['_BASEOPTION']._serialized_end=755
  _globals['_GUARD']._serialized_start=757
  _globals['_GUARD']._serialized_end=800
  _globals['_GUARDLEADER']._serialized_start=802
  _globals['_GUARDLEADER']._serialized_end=840
  _globals['_GUARDLEADEROPTION']._serialized_start=842
  _globals['_GUARDLEADEROPTION']._serialized_end=892
  _globals['_GUARDOPTION']._serialized_start=894
  _globals['_GUARDOPTION']._serialized_end=969
  _globals['_MEDAL']._serialized_start=972
  _globals['_MEDAL']._serialized_end=1451
  _globals['_MEDALOPTION']._serialized_start=1454
  _globals['_MEDALOPTION']._serialized_end=1610
  _globals['_OFFICIALINFO']._serialized_start=1612
  _globals['_OFFICIALINFO']._serialized_end=1683
  _globals['_RISKCTRL']._serialized_start=1685
  _globals['_RISKCTRL']._serialized_end=1786
  _globals['_RISKCTRLINFO']._serialized_start=1788
  _globals['_RISKCTRLINFO']._serialized_end=1830
  _globals['_ROOMANONCTRL']._serialized_start=1832
  _globals['_ROOMANONCTRL']._serialized_end=1920
  _globals['_TITLE']._serialized_start=1922
  _globals['_TITLE']._serialized_end=1977
  _globals['_TITLEOPTION']._serialized_start=1979
  _globals['_TITLEOPTION']._serialized_end=2032
  _globals['_USERHEADFRAME']._serialized_start=2034
  _globals['_USERHEADFRAME']._serialized_end=2080
  _globals['_USERINFO']._serialized_start=2083
  _globals['_USERINFO']._serialized_end=2581
  _globals['_WEALTH']._serialized_start=2583
  _globals['_WEALTH']._serialized_end=2627
  _globals['_WEALTHOPTION']._serialized_start=2629
  _globals['_WEALTHOPTION']._serialized_end=2714
  _globals['_INTERACTWORD']._serialized_start=2717
  _globals['_INTERACTWORD']._serialized_end=4069
  _globals['_INTERACTWORD_CONTRIBUTIONINFO']._serialized_start=3589
  _globals['_INTERACTWORD_CONTRIBUTIONINFO']._serialized_end=3622
  _globals['_INTERACTWORD_CONTRIBUTIONINFOV2']._serialized_start=3624
  _globals['_INTERACTWORD_CONTRIBUTIONINFOV2']._serialized_end=3692
  _globals['_INTERACTWORD_FANSMEDALINFO']._serialized_start=3695
  _globals['_INTERACTWORD_FANSMEDALINFO']._serialized_end=3984
  _globals['_INTERACTWORD_USERANCHORRELATION']._serialized_start=3986
  _globals['_INTERACTWORD_USERANCHORRELATION']._serialized_end=4069
# @@protoc_insertion_point(module_scope)
"""

    @classmethod
    def _get_online_rank_v3_module(cls):
        if cls._online_rank_v3_mod is None:
            with cls._mod_lock:
                if cls._online_rank_v3_mod is None:
                    cls._online_rank_v3_mod = Tools.str_to_module("online_rank_v3_pb2", cls.online_rank_v3_pb2)
        return cls._online_rank_v3_mod

    @classmethod
    def _get_interact_word_v2_module(cls):
        if cls._interact_word_v2_mod is None:
            with cls._mod_lock:
                if cls._interact_word_v2_mod is None:
                    cls._interact_word_v2_mod = Tools.str_to_module("interact_word_v2_pb2", cls.interact_word_v2_pb2)
        return cls._interact_word_v2_mod

    # 更完整的解决方案：使用protobuf库编译proto文件
    def decode_online_rank_v3_protobuf(self, base64_string):
        """
        使用protobuf库完整解码（缓存编译模块，避免每条消息重复 exec）
        """
        online_rank_v3_pb2 = self._get_online_rank_v3_module()
        pb_data = base64.b64decode(base64_string)
        message = online_rank_v3_pb2.GoldRankBroadcast()
        message.ParseFromString(pb_data)

        # 转换为字典
        return self.protobuf_to_dict(message)

    def decode_interact_word_v2_protobuf(self, base64_string):
        """
        使用protobuf库完整解码（缓存编译模块，避免每条消息重复 exec）
        """
        interact_word_v2_pb2 = self._get_interact_word_v2_module()
        pb_data = base64.b64decode(base64_string)
        message = interact_word_v2_pb2.InteractWord()
        message.ParseFromString(pb_data)

        # 转换为字典
        return self.protobuf_to_dict(message)

    def protobuf_to_dict(self, obj):
        """将protobuf对象转换为字典"""
        result = {}

        for field in obj.DESCRIPTOR.fields:
            field_name = field.name
            value = getattr(obj, field_name)

            if field.label == field.LABEL_REPEATED:
                # 重复字段
                result[field_name] = [self.protobuf_to_dict(item) if hasattr(item, 'DESCRIPTOR') else item
                                      for item in value]
            elif field.type == field.TYPE_MESSAGE:
                # 消息类型字段
                if hasattr(value, 'DESCRIPTOR'):
                    result[field_name] = self.protobuf_to_dict(value)
                else:
                    result[field_name] = value
            else:
                # 基本类型字段
                result[field_name] = value

        return result


class OptimizedMessageDeduplication:
    """优化的消息去重类"""

    def __init__(self, max_size: int = 1000, ttl_seconds: int = 5):
        """
        Args:
            max_size: 最大存储数量
            ttl_seconds: 消息存活时间（秒），None表示不过期
        """
        self.max_size = max_size
        """最大存储数量"""
        self.ttl_seconds = ttl_seconds
        """消息存活时间（秒），None表示不过期"""
        # 使用OrderedDict同时维护顺序和快速查找
        self.message_store = OrderedDict()  # {hash: timestamp}

    def add(self, message: str) -> bool:
        """添加消息，返回True如果是新消息"""
        message_hash = self._get_hash(message)
        current_time = time.time()

        # 清理过期消息
        if self.ttl_seconds:
            self._cleanup_expired(current_time)

        # 检查是否重复
        if message_hash in self.message_store:
            # 同步更新时间戳并移至末尾，保持 OrderedDict 时间单调递增
            self.message_store[message_hash] = current_time
            self.message_store.move_to_end(message_hash)
            return False

        # 添加新消息
        self.message_store[message_hash] = current_time

        # 限制大小
        if len(self.message_store) > self.max_size:
            self.message_store.popitem(last=False)

        return True

    def contains(self, message: str) -> bool:
        """检查消息是否重复"""
        message_hash = self._get_hash(message)

        if self.ttl_seconds:
            self._cleanup_expired(time.time())

        return message_hash in self.message_store

    def _get_hash(self, message: str) -> str:
        """获取消息哈希（使用更快的哈希算法）"""
        return hashlib.md5(message.encode()).hexdigest()
        # 或者使用更快的：return hashlib.sha1(message.encode()).hexdigest()

    def _cleanup_expired(self, current_time: float):
        """清理过期消息"""
        expired_hashes = []

        for msg_hash, timestamp in self.message_store.items():
            if current_time - timestamp > self.ttl_seconds:
                expired_hashes.append(msg_hash)
            else:
                break  # 由于是有序的，后面的都不会过期

        for msg_hash in expired_hashes:
            del self.message_store[msg_hash]

    def size(self) -> int:
        """返回当前消息数量"""
        if self.ttl_seconds:
            self._cleanup_expired(time.time())
        return len(self.message_store)

    def clear(self):
        """清空所有消息"""
        self.message_store.clear()

    def get_memory_usage(self) -> int:
        """估算内存使用（字节）"""
        # 每个条目大约：哈希(32字节) + 时间戳(8字节) + 字典开销
        return len(self.message_store) * 50  # 近似值


class BiliDanmu:

    def __init__(self, headers: dict):
        self.headers = headers
        self.cookie = headers['cookie']

    def _get_websocket_client(self, roomid: int):
        danmu_info = WbiSigna(self.headers, GlobalVariableOfData.sslVerification).get_danmu_info(roomid)
        if not danmu_info or not danmu_info.get("success") or not danmu_info.get("data"):
            raise RuntimeError(f"获取弹幕服务器信息失败: {danmu_info}")
        host_list = danmu_info['data'].get('host_list') or []
        if not host_list:
            raise RuntimeError("弹幕服务器列表为空")
        token = danmu_info['data']['token']
        host = host_list[-1]
        wss_url = f"wss://{host['host']}:{host['wss_port']}/sub"

        user_info_resp = BilibiliCSRFAuthenticator(self.headers, GlobalVariableOfData.sslVerification).get_user_live_info()
        if not user_info_resp or not user_info_resp.get("success") or not user_info_resp.get("data"):
            raise RuntimeError(f"获取直播用户信息失败: {user_info_resp}")
        user_info = user_info_resp['data']
        cookies = Tools.parse_cookie(self.cookie)
        auth_body = {
            "uid": user_info["uid"],
            "roomid": roomid,
            "protover": 2,
            "buvid": cookies.get('buvid3', ''),
            "platform": "web",
            "type": 3,
            "key": token
        }
        return wss_url, auth_body

    def connect_room(self, roomid: int, num_r: int = 6, connection_interval: float = 0.6):
        """
        连接直播间
        Args:
            roomid: 直播间真实id
            num_r: 同时连接多个弹幕减少丢包
            connection_interval: 同时连接多个弹幕的间隔秒

        Returns:
            ws客户端实例
        """
        wss_url, auth_body = self._get_websocket_client(roomid)
        return self._WebSocketClient(wss_url, auth_body, num_r, connection_interval)

    class _WebSocketClient:

        def __init__(self, url: str, auth_body: dict[str, Union[str, int]], num_r: int, connection_interval: float):
            self.url = url
            self.auth_body = auth_body
            self.HEARTBEAT_INTERVAL = 20
            """心跳间隔"""
            self.num_r = num_r
            """同时连接多个弹幕减少丢包"""
            self.connection_interval = connection_interval
            """同时连接多个弹幕的间隔秒"""
            self.o_m_d = OptimizedMessageDeduplication()
            """用于多弹幕返回去重的实例"""
            self.replyAuthenticationPackageCallable: Callable[[str], None] = lambda a: None
            """接收认证包回复的回调函数， 参数为接收到的数据"""
            self.ordinaryBagCallable: Callable[[Dict[str, Any]], None] = lambda a: None
            """接收普通包 (命令)的回调函数， 参数为接收到的数据"""
            self.sendAuthenticationPackageReplyCallable: Callable[[bytes], None] = lambda a: None
            """接收到发送认证包后的回复时的回调函数，参数为接收到的数据"""
            self.connectionFailureCallback: Callable[[int, int], None] = lambda delay, retry_count: None
            """连接失败回调，参数为（重试间隔，当前重试次数）"""
            self.authenticationResponseTimeoutCallback: Callable[[], None] = lambda: None
            """认证响应超时回调，无参"""
            self.authenticationFailureCallback: Callable = lambda e: None
            """认证失败回调，参数为错误"""
            self.heartRateCallback: Callable = lambda: None
            """心率回调，无参"""
            self.heartRateFailureCallback: Callable = lambda e: None
            """心率失败回调，参数为错误"""
            self.multipleMessagesCallback: Callable[[int], None] = lambda num_item: None
            """启动多个弹幕回调，参数为弹幕连接数量"""
            self.multipleMessagesSuccessCallback: Callable[[], None] = lambda: None
            """多个弹幕启动成功回调，无参"""
            self.messagesStopCallback: Callable[[], None] = lambda: None
            """收到弹幕停止回调，无参"""
            self.interruptStartupCallback: Callable[[], None] = lambda: None
            """启动时中断回调，无参"""
            self.abnormalStartupCallback: Callable = lambda e: None
            """启动时异常回调，参数为错误"""
            self.stopConnectionCallback: Callable[[], None] = lambda: None
            """停止连接回调，无参"""
            self.connectionStoppedCallback: Callable[[], None] = lambda: None
            """连接已停止回调，无参"""
            self.connection_tasks = []  # 异步任务列表
            self._heartbeat_tasks: Set[asyncio.Task] = set()
            self._proto_decoder = DanmuProtoDecoder()
            self.running = False
            self._stop_event: Optional[asyncio.Event] = None  # 在事件循环内初始化
            self._loop = None  # 存储事件循环引用

        async def connect(self):
            base_delay = 3
            retry_count = 0
            max_retries = 5

            while self.running and retry_count < max_retries:
                heartbeat_task = None
                try:
                    async with websockets.connect(
                            self.url,
                            ping_interval=20,
                            ping_timeout=10,
                            close_timeout=10
                    ) as ws:
                        heartbeat_task = await self.on_open(ws)
                        retry_count = 0  # 成功连接后重置重试计数

                        while self.running:
                            try:
                                message = await asyncio.wait_for(ws.recv(), timeout=10.0)
                                await self.on_message(message)
                            except asyncio.TimeoutError:
                                if not self.running:
                                    break
                                try:
                                    await ws.send(self.pack(None, 2))
                                except Exception:
                                    break
                            except websockets.exceptions.ConnectionClosed:
                                break

                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if not self.running:
                        break
                    retry_count += 1
                    delay = base_delay * (2 ** retry_count)

                    asyncio.create_task(self._connection_failure_callback(delay, retry_count))
                    await asyncio.sleep(delay)
                finally:
                    if heartbeat_task and not heartbeat_task.done():
                        heartbeat_task.cancel()
                        self._heartbeat_tasks.discard(heartbeat_task)

        async def _connection_failure_callback(self, delay, retry_count):
            self.connectionFailureCallback(delay, retry_count)

        async def on_open(self, ws):
            """
            wss 认证和心跳
            Args:
                ws: wss 对象
            """
            try:
                # 先发送认证包
                await ws.send(self.pack(self.auth_body, 7))

                # 等待认证响应
                try:
                    auth_response: bytes = await asyncio.wait_for(ws.recv(), timeout=10)
                    # 异步处理认证响应
                    asyncio.create_task(self._handle_certification_response(auth_response))
                    # 启动心跳任务并纳入生命周期管理
                    hb_task = asyncio.create_task(self.send_heartbeat(ws))
                    self._heartbeat_tasks.add(hb_task)
                    hb_task.add_done_callback(self._heartbeat_tasks.discard)
                    return hb_task
                except asyncio.TimeoutError:
                    asyncio.create_task(self._authentication_response_timeout_callback())
                    raise

            except Exception as e:
                asyncio.create_task(self._authentication_failure_callback(e))
                raise

        async def _authentication_response_timeout_callback(self):
            """异步处理认证响应"""
            self.authenticationResponseTimeoutCallback()

        async def _authentication_failure_callback(self, e):
            """异步处理认证响应"""
            self.authenticationFailureCallback(e)

        async def _handle_certification_response(self, auth_response: bytes):
            """异步处理认证响应"""
            self.sendAuthenticationPackageReplyCallable(auth_response)

        async def send_heartbeat(self, ws):
            """发送心跳"""
            while self.running:
                try:
                    asyncio.create_task(self._heart_rate_callback())
                    await ws.send(self.pack(None, 2))
                    await asyncio.sleep(self.HEARTBEAT_INTERVAL)
                except websockets.exceptions.ConnectionClosed:
                    break
                except Exception as e:
                    asyncio.create_task(self._heart_rate_failure_callback(e))
                    break

        async def _heart_rate_callback(self):
            self.heartRateCallback()

        async def _heart_rate_failure_callback(self, e):
            self.heartRateFailureCallback(e)

        async def on_message(self, message):
            if isinstance(message, bytes):
                await self.unpack(message)

        def pack(self, content: Optional[dict], code: int) -> bytes:
            """
            wss 消息打包
            Args:
                content: 消息内容
                code:
                    操作码 (封包类型)

                        - 2	心跳包
                        - 3	心跳包回复 (人气值)
                        - 5	普通包 (命令)
                        - 7	认证包
                        - 8	认证包回复

            Returns:打包后待发送的 wss 消息
            """
            content_bytes = json.dumps(content).encode('utf-8') if content else b''
            header = (len(content_bytes) + 16).to_bytes(4, 'big') + \
                     (16).to_bytes(2, 'big') + \
                     (0).to_bytes(2, 'big') + \
                     code.to_bytes(4, 'big') + \
                     (1).to_bytes(4, 'big')
            return header + content_bytes

        async def unpack(self, byte_buffer: bytes):
            buf_len = len(byte_buffer)
            offset = 0
            while offset + 16 <= buf_len:
                package_len = int.from_bytes(byte_buffer[offset:offset + 4], 'big')
                head_length = int.from_bytes(byte_buffer[offset + 4:offset + 6], 'big')
                prot_ver = int.from_bytes(byte_buffer[offset + 6:offset + 8], 'big')
                opt_code = int.from_bytes(byte_buffer[offset + 8:offset + 12], 'big')

                if head_length < 16 or package_len < head_length or offset + package_len > buf_len:
                    break

                content_bytes = byte_buffer[offset + head_length:offset + package_len]
                offset += package_len

                if prot_ver == 2:
                    try:
                        decompressed = zlib.decompress(content_bytes)
                    except Exception:
                        continue
                    await self.unpack(decompressed)
                    continue
                elif prot_ver == 3:
                    continue

                # opt_code == 3 为二进制 4 字节人气值心跳回复，直接跳过 UTF-8 解码以免中断后续分包
                if opt_code == 3:
                    continue

                content = content_bytes.decode('utf-8', errors='ignore')
                if not content or not self.o_m_d.add(content):
                    continue

                if opt_code == 5:  # SEND_SMS_REPLY
                    try:
                        content_dict: dict = json.loads(content)
                        cmd = content_dict.get('cmd')
                        if cmd == "INTERACT_WORD_V2":
                            content_dict['data'] = self._proto_decoder.decode_interact_word_v2_protobuf(
                                content_dict['data']['pb'])
                        elif cmd == "ONLINE_RANK_V3":
                            content_dict['data'] = self._proto_decoder.decode_online_rank_v3_protobuf(
                                content_dict['data']['pb'])

                        # 异步处理回调
                        asyncio.create_task(self._handle_opt_code5(content_dict))
                    except Exception:
                        pass
                elif opt_code == 8:  # AUTH_REPLY
                    asyncio.create_task(self._handle_opt_code8(content))

        async def _handle_opt_code8(self, content: str):
            """异步处理 opt_code 8 回调"""
            self.replyAuthenticationPackageCallable(content)

        async def _handle_opt_code5(self, content_dict: dict):
            """异步处理 opt_code 5 回调"""
            self.ordinaryBagCallable(content_dict)

        async def start_async(self):
            """异步启动方法 - 会一直运行直到收到停止信号"""
            self.running = True
            self._loop = asyncio.get_running_loop()  # 获取当前运行的事件循环
            self._stop_event = asyncio.Event()
            self.connection_tasks.clear()

            asyncio.create_task(self._multiple_messages_callback(self.num_r))

            # 创建多个连接任务
            for i in range(self.num_r):
                if not self.running:
                    break
                task = asyncio.create_task(self.connect(), name=f"DanmuConn-{i}")
                self.connection_tasks.append(task)
                if i < self.num_r - 1:  # 最后一个连接不需要等待
                    await asyncio.sleep(self.connection_interval)  # 间隔连接

            if self.running:
                asyncio.create_task(self._multiple_messages_success_callback())

            # 等待停止信号
            await self._stop_event.wait()

            asyncio.create_task(self._messages_stop_callback())

        async def _multiple_messages_callback(self, num):
            self.multipleMessagesCallback(num)

        async def _multiple_messages_success_callback(self):
            self.multipleMessagesSuccessCallback()

        async def _messages_stop_callback(self):
            self.messagesStopCallback()

        def start(self):
            """同步启动方法（包装异步方法）"""
            self.running = True
            try:
                # 运行异步启动方法
                asyncio.run(self.start_async())
            except KeyboardInterrupt:
                self.interruptStartupCallback()
                self.stop()
            except Exception as e:
                self.abnormalStartupCallback(e)
                self.stop()

        async def _interrupt_startup_callback(self):
            self.interruptStartupCallback()

        async def _abnormal_startup_callback(self, e):
            self.abnormalStartupCallback(e)

        async def stop_async(self):
            """异步停止方法"""
            if not self.running and not self.connection_tasks and not self._heartbeat_tasks:
                return

            self.running = False
            if self._stop_event is not None:
                self._stop_event.set()  # 触发停止信号

            asyncio.create_task(self._stop_connection_callback())

            # 取消所有心跳任务
            for hb_task in list(self._heartbeat_tasks):
                if not hb_task.done():
                    hb_task.cancel()
            if self._heartbeat_tasks:
                await asyncio.gather(*list(self._heartbeat_tasks), return_exceptions=True)
                self._heartbeat_tasks.clear()

            # 取消所有连接任务
            for task in self.connection_tasks:
                if not task.done():
                    task.cancel()

            # 等待所有任务完成
            if self.connection_tasks:
                await asyncio.gather(*self.connection_tasks, return_exceptions=True)
                self.connection_tasks.clear()

            asyncio.create_task(self._connection_stopped_callback())

        async def _stop_connection_callback(self):
            self.stopConnectionCallback()

        async def _connection_stopped_callback(self):
            self.connectionStoppedCallback()

        def stop(self):
            """同步/跨线程安全停止方法"""
            self.running = False
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None

            if self._loop is not None and self._loop.is_running():
                if running_loop is self._loop:
                    asyncio.create_task(self.stop_async())
                else:
                    asyncio.run_coroutine_threadsafe(self.stop_async(), self._loop)
            elif running_loop is not None:
                asyncio.create_task(self.stop_async())


class WebSocketServer:
    def __init__(self, host='0.0.0.0', port=8765):
        self.host = host
        self.port = port
        self.connected_clients: Set = set()
        self.server: Optional[websockets.WebSocketServer] = None
        self.danmu_processor = None
        self.running = False
        self._server_task: Optional[asyncio.Task] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.registerCallback: Callable = lambda clients_count: None
        """注册新的客户端连接回调, 参数为注册用户数量"""
        self.unregisterCallback: Callable = lambda clients_count: None
        """客户端断开回调, 参数为注册用户数量"""
        self.startServerCallback: Callable = lambda host, port: None
        """服务器启动回调, 参数为注册用户数量"""
        self.serverCancelledCallback: Callable = lambda: None
        """服务器取消回调, 无参"""
        self.serverErroCallback: Callable = lambda erroMessage: None
        """服务器错误回调, 参数为错误信息"""
        self.serverStopCallback: Callable = lambda: None
        """服务器停止回调, 无参"""

    async def register(self, websocket):
        """注册新的客户端连接"""
        self.connected_clients.add(websocket)
        self.registerCallback(len(self.connected_clients))

        # 发送欢迎消息
        welcome_msg = {
            "type": "system",
            "messageData": "弹幕服务器连接成功",
            "timestamp": time.time(),
            "clients_count": len(self.connected_clients)
        }
        await websocket.send(json.dumps(welcome_msg))

    async def unregister(self, websocket):
        """移除断开连接的客户端"""
        if websocket in self.connected_clients:
            self.connected_clients.remove(websocket)
            self.unregisterCallback(len(self.connected_clients))

    async def broadcast_message(self, message: Dict[str, Any]):
        """向所有连接的客户端广播消息"""
        if not self.connected_clients:
            return

        message_json = json.dumps(message, ensure_ascii=False)
        clients = list(self.connected_clients)

        results = await asyncio.gather(
            *(client.send(message_json) for client in clients),
            return_exceptions=True
        )

        # 移除发送失败/已断开连接的客户端
        for client, result in zip(clients, results):
            if isinstance(result, Exception):
                await self.unregister(client)

    async def handle_client(self, websocket):
        """处理客户端连接"""
        await self.register(websocket)
        try:
            # 保持连接，等待客户端消息
            async for message in websocket:
                try:
                    data = json.loads(message)
                    await self.handle_client_message(websocket, data)
                except json.JSONDecodeError:
                    error_msg = {
                        "type": "error",
                        "messageData": "无效的JSON格式",
                        "timestamp": time.time()
                    }
                    await websocket.send(json.dumps(error_msg))
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            await self.unregister(websocket)

    async def handle_client_message(self, websocket, data: Dict[str, Any]):
        """处理来自客户端的消息"""
        message_type = data.get("type")

        if message_type == "ping":
            # 响应 ping 消息
            pong_msg = {
                "type": "pong",
                "timestamp": time.time()
            }
            await websocket.send(json.dumps(pong_msg))
        elif message_type == "get_stats":
            # 返回服务器统计信息
            stats_msg = {
                "type": "stats",
                "clients_count": len(self.connected_clients),
                "timestamp": time.time()
            }
            await websocket.send(json.dumps(stats_msg))

    async def send_danmu_message(self, danmu_data: Dict[str, Any]):
        """发送弹幕消息（异步版本）"""
        await self.broadcast_message(danmu_data)

    def send_danmu_message_sync(self, danmu_data: Dict[str, Any]):
        """同步方式发送弹幕消息（用于从其他线程调用）"""
        if self.running and self._loop is not None and self._loop.is_running():
            asyncio.run_coroutine_threadsafe(
                self.send_danmu_message(danmu_data),
                self._loop
            )

    async def start_server_async(self):
        """异步启动 WebSocket 服务器"""
        self.running = True
        self._loop = asyncio.get_running_loop()
        self.server = await websockets.serve(
            self.handle_client,
            self.host,
            self.port
        )
        self.startServerCallback(self.host, self.port)

        # 保持服务器运行
        await self.server.wait_closed()

    async def start_server(self):
        """启动服务器（包装方法）"""
        try:
            await self.start_server_async()
        except asyncio.CancelledError:
            self.serverCancelledCallback()
        except Exception as e:
            self.serverErroCallback(e)
        finally:
            await self.stop_server_async()

    async def stop_server_async(self):
        """异步停止服务器"""
        self.running = False

        # 关闭所有客户端连接
        if self.connected_clients:
            close_tasks = []
            for client in list(self.connected_clients):
                close_tasks.append(asyncio.create_task(client.close()))
            if close_tasks:
                await asyncio.gather(*close_tasks, return_exceptions=True)
            self.connected_clients.clear()

        # 停止服务器
        if self.server:
            self.server.close()
            await self.server.wait_closed()

        # 取消服务器任务
        if self._server_task and not self._server_task.done():
            self._server_task.cancel()

        self.serverStopCallback()

    def stop_server(self):
        """同步/跨线程安全停止服务器"""
        self.running = False
        if self._server_task and not self._server_task.done():
            if self._loop is not None and self._loop.is_running():
                try:
                    current_loop = asyncio.get_running_loop()
                except RuntimeError:
                    current_loop = None
                if current_loop is self._loop:
                    self._server_task.cancel()
                else:
                    self._loop.call_soon_threadsafe(self._server_task.cancel)
            else:
                self._server_task.cancel()

    async def run_forever(self):
        """运行服务器直到停止"""
        self._server_task = asyncio.create_task(self.start_server())
        try:
            await self._server_task
        except asyncio.CancelledError:
            self.serverCancelledCallback()


class OperationResult(TypedDict, total=False):
    """操作结果类型定义"""
    success: bool
    message: str
    user_id: Optional[str]
    data: Optional[Dict]


class UserInfo(TypedDict, total=False):
    """用户信息类型定义"""
    user_id: str
    is_default: bool
    last_updated: Optional[str]


class BilibiliUserConfigManager:
    """
    B站用户配置管理器，负责用户登录信息的增删改查操作。

    配置文件采用JSON格式，结构示例：
    {
        "default_user": "12345",
        "users": {
            "12345": {
                "DedeUserID": "12345",
                "DedeUserID__ckMd5": "xxxxxxxx",
                "SESSDATA": "xxxxxxxx",
                "bili_jct": "xxxxxxxx",
                "buvid3": "xxxxxxxx",
                "b_nut": "xxxxxxxx",
                "last_updated": "2023-01-01T00:00:00"
            }
        }
    }
    """

    # 必需的cookie字段
    REQUIRED_COOKIE_KEYS = {
        "DedeUserID", "DedeUserID__ckMd5", "SESSDATA",
        "bili_jct", "buvid3", "b_nut"
    }

    # 最小必需的cookie字段（用于更新操作）
    MIN_REQUIRED_KEYS = {"DedeUserID", "SESSDATA", "bili_jct"}

    def __init__(self, config_path: Union[str, pathlib.Path]):
        """
        初始化配置文件管理器

        Args:
            config_path: 配置文件路径
        """
        self.config_path = pathlib.Path(config_path)
        self._cache_config: Optional[Dict] = None
        self._cache_stat: Optional[tuple] = None
        self._ensure_config_file()

    def _ensure_config_file(self) -> OperationResult:
        """确保配置文件存在且结构有效"""
        try:
            if not self.config_path.exists():
                self.config_path.parent.mkdir(parents=True, exist_ok=True)
                initial_config = {
                    "default_user": None,
                    "users": {}
                }
                return self._write_config(initial_config)

            config = self._read_config()
            if not isinstance(config, dict):
                return self._create_error_result("配置文件格式错误")

            # 修复旧格式配置文件
            if "users" not in config:
                users = {}
                for key, value in config.items():
                    if key != "DefaultUser" and isinstance(value, dict):
                        users[key] = value

                default_user = config.get("DefaultUser")
                new_config = {
                    "default_user": default_user,
                    "users": users
                }
                return self._write_config(new_config)

            return self._create_success_result("配置文件检查完成")

        except Exception as e:
            return self._create_error_result(f"配置文件初始化失败: {str(e)}")

    def _read_config(self) -> Dict:
        """读取配置文件内容（按文件 mtime+size 缓存，避免高频重复磁盘 I/O）"""
        try:
            st = self.config_path.stat()
            sig = (st.st_mtime_ns, st.st_size)
            if self._cache_config is not None and self._cache_stat == sig:
                return {
                    "default_user": self._cache_config.get("default_user"),
                    "users": {k: v.copy() for k, v in self._cache_config.get("users", {}).items()}
                }
            with open(self.config_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            if isinstance(data, dict) and "users" in data:
                self._cache_config = {
                    "default_user": data.get("default_user"),
                    "users": {k: v.copy() if isinstance(v, dict) else v for k, v in data.get("users", {}).items()}
                }
                self._cache_stat = sig
            return data
        except (FileNotFoundError, json.JSONDecodeError) as e:
            self._cache_config = None
            self._cache_stat = None
            raise RuntimeError(f"配置文件损坏或格式错误: {str(e)}")

    def _write_config(self, config: Dict) -> OperationResult:
        """原子写入配置文件，防止中途异常损坏配置"""
        tmp_path = self.config_path.with_suffix(self.config_path.suffix + ".tmp")
        try:
            self.config_path.parent.mkdir(parents=True, exist_ok=True)
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(config, f, ensure_ascii=False, indent=4)
            os.replace(tmp_path, self.config_path)
            st = self.config_path.stat()
            self._cache_config = {
                "default_user": config.get("default_user"),
                "users": {k: v.copy() if isinstance(v, dict) else v for k, v in config.get("users", {}).items()}
            }
            self._cache_stat = (st.st_mtime_ns, st.st_size)
            return self._create_success_result("配置文件写入成功")
        except Exception as e:
            self._cache_config = None
            self._cache_stat = None
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except Exception:
                pass
            return self._create_error_result(f"配置文件写入失败: {str(e)}")

    def _validate_cookies(self, cookies: Dict[str, str], required_keys: set) -> OperationResult:
        """验证cookie字段完整性"""
        if not isinstance(cookies, dict):
            return self._create_error_result("cookies参数必须是字典类型")

        missing_keys = required_keys - cookies.keys()
        if missing_keys:
            return self._create_error_result(f"缺少必要字段: {', '.join(missing_keys)}")

        return self._create_success_result("cookie验证通过")

    def _create_success_result(self, message: str = "操作成功",
                               user_id: Optional[str] = None,
                               data: Optional[Dict] = None) -> OperationResult:
        """创建成功结果"""
        result: OperationResult = {"success": True, "message": message}
        if user_id is not None:
            result["user_id"] = user_id
        if data is not None:
            result["data"] = data
        return result

    def _create_error_result(self, message: str) -> OperationResult:
        """创建错误结果"""
        return {"success": False, "message": message}

    def add_user(self, cookies: Dict[str, str]) -> OperationResult:
        """
        添加新用户配置

        Args:
            cookies: 包含完整cookie信息的字典

        Returns:
            操作结果字典
        """
        try:
            # 验证cookie完整性
            validation_result = self._validate_cookies(cookies, self.REQUIRED_COOKIE_KEYS)
            if not validation_result["success"]:
                return validation_result

            uid = str(cookies["DedeUserID"])
            config = self._read_config()

            # 检查用户是否已存在
            if uid in config["users"]:
                return self._create_error_result(f"用户 {uid} 已存在，请使用update_user进行更新")

            # 添加时间戳
            was_empty = not config["users"]
            user_data = cookies.copy()
            user_data["last_updated"] = datetime.now().isoformat()

            config["users"][uid] = user_data

            # 如果是第一个用户，自动设置为默认用户
            if (not config["default_user"]) and was_empty:
                config["default_user"] = uid

            write_result = self._write_config(config)
            if not write_result["success"]:
                return write_result

            return self._create_success_result("用户添加成功", user_id=uid)

        except Exception as e:
            return self._create_error_result(f"添加用户失败: {str(e)}")

    def delete_user(self, user_id: Union[int, str]) -> OperationResult:
        """
        删除用户配置

        Args:
            user_id: 要删除的用户ID

        Returns:
            操作结果字典
        """
        try:
            config = self._read_config()
            user_id_str = str(user_id)

            if user_id_str not in config["users"]:
                return self._create_error_result(f"用户 {user_id_str} 不存在")

            # 检查是否为默认用户
            if config["default_user"] == user_id_str:
                return self._create_error_result("不能删除默认用户，请先更改默认用户设置")

            del config["users"][user_id_str]

            write_result = self._write_config(config)
            if not write_result["success"]:
                return write_result

            return self._create_success_result("用户删除成功", user_id=user_id_str)

        except Exception as e:
            return self._create_error_result(f"删除用户失败: {str(e)}")

    def update_user(self, cookies: Dict[str, str], set_as_default: bool = False) -> OperationResult:
        """
        更新用户配置

        Args:
            cookies: 包含cookie信息的字典
            set_as_default: 是否设为默认用户

        Returns:
            操作结果字典
        """
        try:
            # 验证最小必需字段
            validation_result = self._validate_cookies(cookies, self.MIN_REQUIRED_KEYS)
            if not validation_result["success"]:
                return validation_result

            uid = str(cookies["DedeUserID"])
            config = self._read_config()

            if uid not in config["users"]:
                return self._create_error_result(f"用户 {uid} 不存在")

            # 更新用户数据
            config["users"][uid].update(cookies)
            config["users"][uid]["last_updated"] = datetime.now().isoformat()

            # 设置默认用户
            if set_as_default:
                config["default_user"] = uid

            write_result = self._write_config(config)
            if not write_result["success"]:
                return write_result

            message = "用户更新成功" + ("并设置为默认用户" if set_as_default else "")
            return self._create_success_result(message, user_id=uid)

        except Exception as e:
            return self._create_error_result(f"更新用户失败: {str(e)}")

    def set_default_user(self, user_id: Union[int, str]) -> OperationResult:
        """
        设置默认用户

        Args:
            user_id: 要设置为默认用户的用户ID

        Returns:
            操作结果字典
        """
        try:
            config = self._read_config()
            user_id_str = str(user_id)

            if user_id_str not in config["users"]:
                return self._create_error_result(f"用户 {user_id_str} 不存在")

            config["default_user"] = user_id_str
            write_result = self._write_config(config)
            if not write_result["success"]:
                return write_result

            return self._create_success_result("默认用户设置成功", user_id=user_id_str)

        except Exception as e:
            return self._create_error_result(f"设置默认用户失败: {str(e)}")

    def clear_default_user(self) -> OperationResult:
        """
        清空默认用户设置

        Returns:
            操作结果字典
        """
        try:
            config = self._read_config()
            config["default_user"] = None
            write_result = self._write_config(config)
            if not write_result["success"]:
                return write_result

            return self._create_success_result("默认用户已清除")

        except Exception as e:
            return self._create_error_result(f"清除默认用户失败: {str(e)}")

    def get_user_cookies(self, user_id: Optional[Union[int, str]] = None) -> OperationResult:
        """
        获取指定用户的cookie信息

        Args:
            user_id: 用户ID，None表示获取默认用户

        Returns:
            操作结果字典，包含cookie数据
        """
        try:
            config = self._read_config()

            # 获取目标用户ID
            if user_id is None:
                target_user_id = config.get("default_user")
                if target_user_id is None:
                    return self._create_error_result("未设置默认用户")
            else:
                target_user_id = str(user_id)

            # 检查用户是否存在
            if target_user_id not in config["users"]:
                return self._create_error_result(f"用户 {target_user_id} 不存在")

            user_data = config["users"][target_user_id].copy()
            return self._create_success_result(
                "获取用户cookie成功",
                user_id=target_user_id,
                data=user_data
            )

        except Exception as e:
            return self._create_error_result(f"获取用户cookie失败: {str(e)}")

    def get_all_users(self) -> OperationResult:
        """
        获取所有用户信息列表

        Returns:
            操作结果字典，包含用户列表
        """
        try:
            config = self._read_config()
            default_user = config.get("default_user")

            users: List[UserInfo] = []
            for uid, user_data in config["users"].items():
                user_info: UserInfo = {
                    "user_id": uid,
                    "is_default": uid == default_user,
                    "last_updated": user_data.get("last_updated")
                }
                users.append(user_info)

            return self._create_success_result(
                "获取用户列表成功",
                data={"users": users, "total": len(users)}
            )

        except Exception as e:
            return self._create_error_result(f"获取用户列表失败: {str(e)}")

    def user_exists(self, user_id: Union[int, str]) -> bool:
        """
        检查用户是否存在

        Args:
            user_id: 要检查的用户ID

        Returns:
            True表示用户存在，False表示不存在
        """
        try:
            config = self._read_config()
            return str(user_id) in config["users"]
        except Exception:
            return False

    def get_default_user_id(self) -> Optional[str]:
        """
        获取默认用户ID

        Returns:
            默认用户ID，如果没有设置默认用户则返回None
        """
        try:
            config = self._read_config()
            return config.get("default_user")
        except Exception:
            return None

    def get_user_count(self) -> int:
        """
        获取用户数量

        Returns:
            用户数量
        """
        try:
            config = self._read_config()
            return len(config["users"])
        except Exception:
            return 0


class CommonDataManager:
    """
    管理用户多种类型常用数据的JSON文件

    功能:
    - 管理 {user_id: {data_type1: [item1, item2, ...], data_type2: [...]}} 格式的JSON文件
    - 每种数据类型最多包含5个元素
    - 支持增删改查操作
    - 自动创建不存在的目录和文件
    - 自动转换旧格式数据到新格式

    参数:
        directory: 文件存放目录
        default_data_type: 默认数据类型（用于向后兼容）
    """

    def __init__(self, filepath: Union[str, Path], default_data_type: str = "title"):
        """
        初始化CommonDataManager

        Args:
            filepath: 文件路径
            default_data_type: 默认数据类型（用于处理旧格式数据）
            maximum_quantity_of_elements: 保留的最大元素数
        """
        self.filepath = Path(filepath)
        self.default_data_type = default_data_type
        self.data: Dict[str, Dict[str, List[str]]] = {}

        # 确保目录存在
        self.filepath.parent.mkdir(parents=True, exist_ok=True)

        # 如果文件不存在则创建
        if not self.filepath.exists():
            self._save_data()
        else:
            self._load_data()
            self._convert_old_format()

    def _load_data(self) -> None:
        """从文件加载数据"""
        try:
            with open(self.filepath, 'r', encoding='utf-8') as f:
                self.data = json.load(f)
        except (json.JSONDecodeError, FileNotFoundError):
            # 文件为空或格式错误时创建新文件
            self.data = {}
            self._save_data()

    def _save_data(self) -> None:
        """原子保存数据到文件，避免中途异常损坏数据"""
        self.filepath.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.filepath.with_suffix(self.filepath.suffix + ".tmp")
        try:
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, self.filepath)
        except Exception:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except Exception:
                pass
            raise

    def _convert_old_format(self) -> None:
        """将旧格式数据转换为新格式"""
        needs_save = False

        for user_id, user_data in list(self.data.items()):
            # 如果用户数据是列表格式（旧格式），则转换为新格式
            if isinstance(user_data, list):
                self.data[user_id] = {self.default_data_type: user_data}
                needs_save = True

        if needs_save:
            self._save_data()

    def get_data(self, user_id: Optional[str], data_type: str) -> List[str]:
        """
        获取指定用户的指定类型数据列表

        Args:
            user_id: 用户ID
            data_type: 数据类型

        Returns:
            该用户的指定类型数据列表（如果没有则为空列表）
        """
        if not user_id or user_id not in self.data:
            return []

        return self.data[user_id].get(data_type, [])

    def add_data(self, user_id: Optional[str], data_type: str, item: str, maximum: int = 5) -> None:
        """
        为用户添加新数据项

        特点:
        - 如果数据项已存在，则移动到列表最前面
        - 确保列表长度不超过5个
        - 如果用户不存在，则创建新条目
        - 如果数据类型不存在，则创建新类型

        Args:
            maximum: 保留的最大元素数
            user_id: 用户ID
            data_type: 数据类型
            item: 要添加的数据项
        """
        if not user_id:
            return
        # 确保用户数据存在
        if user_id not in self.data:
            self.data[user_id] = {}

        # 确保数据类型存在
        if data_type not in self.data[user_id]:
            self.data[user_id][data_type] = []

        items = self.data[user_id][data_type]

        # 移除重复项（如果存在）
        if item in items:
            items.remove(item)

        # 添加到列表开头
        items.insert(0, item)

        # 确保不超过5个元素
        if len(items) > maximum:
            items = items[:maximum]

        # 更新数据并保存
        self.data[user_id][data_type] = items
        self._save_data()

    def remove_data(self, user_id: str, data_type: str, item: str) -> bool:
        """
        移除用户的指定数据项

        Args:
            user_id: 用户ID
            data_type: 数据类型
            item: 要移除的数据项

        Returns:
            True: 成功移除
            False: 数据项不存在
        """
        if user_id not in self.data or data_type not in self.data[user_id]:
            return False

        items = self.data[user_id][data_type]

        if item in items:
            items.remove(item)
            # 如果列表为空，则删除数据类型条目
            if not items:
                del self.data[user_id][data_type]
                # 如果用户数据为空，则删除用户条目
                if not self.data[user_id]:
                    del self.data[user_id]
            self._save_data()
            return True
        return False

    def update_data(self, user_id: str, data_type: str, old_item: str, new_item: str) -> bool:
        """
        更新用户的数据项

        Args:
            user_id: 用户ID
            data_type: 数据类型
            old_item: 要替换的旧数据项
            new_item: 新数据项

        Returns:
            True: 更新成功
            False: 旧数据项不存在
        """
        if user_id not in self.data or data_type not in self.data[user_id]:
            return False

        items = self.data[user_id][data_type]

        if old_item in items:
            # 替换数据项并移动到列表前面
            index = items.index(old_item)
            items.pop(index)
            items.insert(0, new_item)
            self._save_data()
            return True
        return False

    def clear_user_data(self, user_id: str, data_type: Optional[str] = None) -> None:
        """
        清除指定用户的指定类型数据或所有数据

        Args:
            user_id: 用户ID
            data_type: 数据类型（如果为None，则清除所有数据）
        """
        if user_id not in self.data:
            return

        if data_type is None:
            # 清除所有数据
            del self.data[user_id]
        elif data_type in self.data[user_id]:
            # 清除指定类型数据
            del self.data[user_id][data_type]
            # 如果用户数据为空，则删除用户条目
            if not self.data[user_id]:
                del self.data[user_id]

        self._save_data()

    def get_all_users(self) -> List[str]:
        """
        获取所有有数据的用户ID列表

        Returns:
            用户ID列表
        """
        return list(self.data.keys())

    def get_user_data_types(self, user_id: str) -> List[str]:
        """
        获取指定用户的所有数据类型

        Args:
            user_id: 用户ID

        Returns:
            数据类型列表
        """
        if user_id not in self.data:
            return []

        return list(self.data[user_id].keys())

    def get_all_data(self) -> Dict[str, Dict[str, List[str]]]:
        """
        获取所有数据

        Returns:
            完整的{user_id: {data_type: items}}字典
        """
        return self.data.copy()

    def __str__(self) -> str:
        """返回数据的字符串表示"""
        return json.dumps(self.data, ensure_ascii=False, indent=2)


class WbiSigna:
    _wbi_keys_cache: Optional[tuple] = None
    _wbi_keys_ts: float = 0.0
    _wbi_keys_ttl: float = 1800.0
    _wbi_keys_lock = threading.Lock()
    _MIXIN_KEY_ENC_TAB = [
        46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49,
        33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40,
        61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11,
        36, 20, 34, 44, 52
    ]

    def __init__(self, headers: dict, verify_ssl: bool = True):
        """
        wbi签名的api
        @param headers: 包含Cookie和User-Agent的请求头字典
        @param verify_ssl: 是否验证SSL证书（默认True，生产环境建议开启）
        """
        self.headers = headers
        self.verify_ssl = verify_ssl

    def _get_wbi_keys(self) -> tuple[str, str]:
        """获取并缓存最新的 img_key 和 sub_key（TTL 30 分钟）"""
        now = time.time()
        with WbiSigna._wbi_keys_lock:
            if WbiSigna._wbi_keys_cache is not None and (now - WbiSigna._wbi_keys_ts) < WbiSigna._wbi_keys_ttl:
                return WbiSigna._wbi_keys_cache

        resp = Tools.get_http_session().get(
            'https://api.bilibili.com/x/web-interface/nav',
            headers=self.headers,
            verify=self.verify_ssl,
            timeout=15
        )
        resp.raise_for_status()
        json_content = resp.json()
        img_url: str = json_content['data']['wbi_img']['img_url']
        sub_url: str = json_content['data']['wbi_img']['sub_url']
        img_key = img_url.rsplit('/', 1)[1].split('.')[0]
        sub_key = sub_url.rsplit('/', 1)[1].split('.')[0]
        with WbiSigna._wbi_keys_lock:
            WbiSigna._wbi_keys_cache = (img_key, sub_key)
            WbiSigna._wbi_keys_ts = time.time()
        return img_key, sub_key

    def wbi(self, data: dict):
        """
        WBI 签名
        @param data: 需要 wbi签名 的 params 参数
        @return: requests的 params 参数
        @rtype: dict
        """
        def getMixinKey(orig: str):
            """对 imgKey 和 subKey 进行字符顺序打乱编码"""
            return reduce(lambda s, i: s + orig[i], WbiSigna._MIXIN_KEY_ENC_TAB, '')[:32]

        def encWbi(params: dict, img_key: str, sub_key: str):
            """为请求参数进行 wbi 签名"""
            mixin_key = getMixinKey(img_key + sub_key)
            params = dict(params)
            params['wts'] = round(time.time())  # 添加 wts 字段
            params = dict(sorted(params.items()))  # 按照 key 重排参数
            # 过滤 value 中的 "!'()*" 字符
            params: Dict[str, str] = {
                k: ''.join(filter(lambda chr: chr not in "!'()*", str(v)))
                for k, v
                in params.items()
            }
            query = urllib.parse.urlencode(params)  # 序列化参数
            wbi_sign = hashlib.md5((query + mixin_key).encode()).hexdigest()  # 计算 w_rid
            params['w_rid'] = wbi_sign
            return params

        img_key, sub_key = self._get_wbi_keys()

        signed_params = encWbi(
            params=data,
            img_key=img_key,
            sub_key=sub_key
        )
        return signed_params

    def get_contribution_rank(self, ruid: int, room_id: int,
                              rank_type: Literal["online_rank", "daily_rank", "weekly_rank", "monthly_rank"],
                              switch: Literal["contribution_rank", "entry_time_rank", "today_rank", "yesterday_rank",
                              "current_week_rank", "last_week_rank", "current_month_rank", "last_month_rank"],
                              page: int = 1, page_size: int = 10) -> Dict[str, Any]:
        """
        获取直播间观众贡献排名

        Args:
            ruid: 直播间主播 mid
            room_id: 直播间 id
            rank_type: 排名类型
                - "online_rank": 在线榜
                - "daily_rank": 日榜
                - "weekly_rank": 周榜
                - "monthly_rank": 月榜
            switch: 具体排名类型
                "online_rank": 在线榜
                    - "contribution_rank": 贡献值
                    - "entry_time_rank": 进房时间
                "daily_rank": 日榜
                    - "today_rank": 当日
                    - "yesterday_rank": 昨日
                "weekly_rank": 周榜
                    - "current_week_rank": 本周
                    - "last_week_rank": 上周
                "monthly_rank": 月榜
                    - "current_month_rank": 本月
                    - "last_month_rank": 上月
            page: 页码，page_size*page<100
            page_size: 每页元素数，page_size*page<100

        Returns:
            包含排名信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的排名数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
            - api_code: B站API错误码（如果有）
        """
        try:
            # 参数验证
            if not ruid or ruid <= 0:
                return {
                    "success": False,
                    "message": "获取贡献排名失败",
                    "error": "主播ID无效",
                    "status_code": None
                }

            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取贡献排名失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            if page <= 0 or page_size <= 0 or page * page_size > 100:
                return {
                    "success": False,
                    "message": "获取贡献排名失败",
                    "error": "页码或每页数量无效（总数不能超过100）",
                    "status_code": None
                }

            # 构建API请求参数
            api_url = "https://api.live.bilibili.com/xlive/general-interface/v1/rank/queryContributionRank"
            params = {
                "ruid": ruid,
                "room_id": room_id,
                "page": page,
                "page_size": page_size,
                "type": rank_type,
                "switch": switch,
                "platform": "web"
            }

            # WBI签名
            signed_params = self.wbi(params)

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=signed_params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取贡献排名失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 成功返回
            return {
                "success": True,
                "message": "贡献排名获取成功",
                "data": result.get("data", {}),
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取贡献排名失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取贡献排名失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取贡献排名失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取贡献排名过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_danmu_info(self, room_id: int) -> Dict[str, Any]:
        """
        获取直播间弹幕服务器信息

        Args:
            room_id: 直播间真实ID

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含弹幕服务器信息等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
            - api_code: B站API返回的错误码（如果有）
        """
        try:
            # 检查房间ID是否有效
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取弹幕服务器信息失败",
                    "error": "房间ID无效",
                    "status_code": None,
                    "api_code": None
                }

            # 构建API请求
            url = 'https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo'
            params = {
                "id": room_id,
            }

            # 使用wbi签名参数
            signed_params = self.wbi(params)

            # 发送请求
            response = Tools.get_http_session().get(
                url=url,
                headers=self.headers,
                params=signed_params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取弹幕服务器信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code"),
                    "response_data": result
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "api_code": result.get("code"),
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "弹幕服务器信息获取成功",
                "data": result["data"],
                "status_code": response.status_code,
                "api_code": result.get("code")
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取弹幕服务器信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取弹幕服务器信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取弹幕服务器信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取弹幕服务器信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_user_space_info(self, mid: int) -> Dict[str, Any]:
        """
        获取用户空间详细信息

        Args:
            mid: 目标用户mid

        Returns:
            包含用户空间信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的用户数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查用户ID是否有效
            if not mid or mid <= 0:
                return {
                    "success": False,
                    "message": "获取用户空间信息失败",
                    "error": "用户ID无效",
                    "status_code": None,
                    "data": None
                }

            # 构建API请求
            api_url = "https://api.bilibili.com/x/space/wbi/acc/info"
            params = self.wbi({"mid": mid})

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取用户空间信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "data": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code"),
                    "data": None
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "data": None,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "用户空间信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取用户空间信息失败",
                "error": "请求超时",
                "status_code": None,
                "data": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取用户空间信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "data": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取用户空间信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "data": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取用户空间信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "data": None
            }

    def send_danmu(self, room_id: int, message: str,
                   fontsize: int = 25, color: int = 16777215, mode: int = 1,
                   bubble: int = 0, reply_mid: int = 0, reply_uname: str = "",
                   dm_type: int = 0, emoticon_unique: str = "") -> Dict[str, Any]:
        """
        发送直播弹幕

        Args:
            room_id: 直播间ID
            message: 弹幕内容
            fontsize: 字体大小，默认25
            color: 颜色值，默认16777215（白色）
            mode: 展示模式，默认1
            bubble: 气泡，默认0
            reply_mid: 要@的用户mid，默认0
            reply_uname: 要@的用户名，默认空
            dm_type: 弹幕类型，0为文字，1为表情，默认0
            emoticon_unique: 表情唯一标识，dm_type=1时使用

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的返回数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
            - api_code: B站API错误码（如果有）
        """
        try:
            # 参数验证
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            if not message or len(message.strip()) == 0:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "弹幕内容不能为空",
                    "status_code": None
                }

            # 从cookie中获取csrf token
            cookie_dict = {}
            if 'cookie' in self.headers:
                cookie_items = self.headers['cookie'].split('; ')
                for item in cookie_items:
                    if '=' in item:
                        key, value = item.split('=', 1)
                        cookie_dict[key] = value

            csrf_token = cookie_dict.get('bili_jct')
            if not csrf_token:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "未找到CSRF token (bili_jct)",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/msg/send"

            # URL参数（WBI签名）
            url_params = {
                "web_location": "444.8"
            }
            signed_url_params = self.wbi(url_params)

            # 表单数据
            form_data = {
                "bubble": bubble,
                "msg": message,
                "color": color,
                "mode": mode,
                "room_type": 0,
                "jumpfrom": 0,
                "reply_mid": reply_mid,
                "reply_attr": 0,
                "replay_dmid": "",
                "statistics": '{"appId":100,"platform":5}',
                "reply_type": 0,
                "reply_uname": reply_uname,
                "data_extend": '{"trackid":"-99998"}',
                "fontsize": fontsize,
                "rnd": int(time.time()),
                "roomid": room_id,
                "csrf": csrf_token,
                "csrf_token": csrf_token
            }

            # 如果是表情弹幕，添加相关参数
            if dm_type == 1:
                form_data["dm_type"] = dm_type
                form_data["emoticonOptions"] = "[object Object]"

            # 发送请求
            response = Tools.get_http_session().post(
                url=api_url,
                headers=self.headers,
                params=signed_url_params,
                data=form_data,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            api_code = result.get("code")
            if api_code != 0:
                error_message = result.get("message", "未知错误")

                # 特殊处理常见的错误码
                if api_code == 10030:
                    error_message = "发送弹幕频率过快，请稍后再试"
                elif api_code == -101:
                    error_message = "账号未登录或登录已过期"
                elif api_code == -111:
                    error_message = "CSRF token校验失败"
                elif api_code == 1003212:
                    error_message = "弹幕内容超出长度限制"

                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": error_message,
                    "status_code": response.status_code,
                    "api_code": api_code
                }

            # 检查屏蔽词导致的发送失败
            msg_content = result.get("msg", "")
            if msg_content in ["f", "k"]:
                error_msg = "因屏蔽词导致发送失败"
                if msg_content == "f":
                    error_msg += "（B站屏蔽词）"
                else:
                    error_msg += "（直播间屏蔽词）"

                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": error_msg,
                    "status_code": response.status_code,
                    "api_code": api_code
                }

            # 成功返回
            return {
                "success": True,
                "message": "弹幕发送成功",
                "data": result.get("data", {}),
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "发送弹幕过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }


class BilibiliLogInRegister:
    """
    B站登录注册相关API
    """

    def __init__(self, headers: Dict[str, str], verify_ssl: bool = True):
        """
        初始化登录注册管理器

        Args:
            headers: 请求头字典
            verify_ssl: 是否验证SSL证书
        """
        self.headers = headers
        self.verify_ssl = verify_ssl

    def generate(self) -> Dict[str, Any]:
        """
        申请登录二维码

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含url和qrcode_key）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            api = 'https://passport.bilibili.com/x/passport-login/web/qrcode/generate'

            # 发送请求
            response = Tools.get_http_session().get(
                url=api,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=10
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "申请二维码失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            try:
                result = response.json()
            except ValueError as e:
                return {
                    "success": False,
                    "message": "申请二维码失败",
                    "error": f"解析响应失败: {str(e)}",
                    "status_code": response.status_code,
                    "api_code": None
                }

            # 检查API返回状态码
            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "申请二维码失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 检查数据是否存在
            data = result.get("data")
            if not data:
                return {
                    "success": False,
                    "message": "申请二维码失败",
                    "error": "API返回数据为空",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 提取必要字段
            url = data.get("url")
            qrcode_key = data.get("qrcode_key")

            if not url or not qrcode_key:
                return {
                    "success": False,
                    "message": "申请二维码失败",
                    "error": "响应中缺少必要的二维码数据",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            return {
                "success": True,
                "message": "二维码申请成功",
                "data": {
                    "url": url,
                    "qrcode_key": qrcode_key
                },
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "申请二维码失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "申请二维码失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "申请二维码失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "申请二维码过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def poll(self, qrcode_key: str) -> Dict[str, Any]:
        """
        获取扫码登陆状态，登陆成功时返回包含 login_url 的数据（由调用方处理重定向）
        """
        try:
            if not qrcode_key or not isinstance(qrcode_key, str):
                return {
                    "success": False,
                    "message": "查询扫码状态失败",
                    "error": "二维码密钥无效",
                    "status_code": None,
                    "api_code": None
                }

            api = f'https://passport.bilibili.com/x/passport-login/web/qrcode/poll?qrcode_key={qrcode_key}'
            log_request("Poll", "GET", api, self.headers)
            response = Tools.get_http_session().get(
                url=api,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=10
            )
            log_response("Poll", response)

            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "查询扫码状态失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            try:
                result = response.json()
            except ValueError as e:
                return {
                    "success": False,
                    "message": "查询扫码状态失败",
                    "error": f"解析响应失败: {str(e)}",
                    "status_code": response.status_code,
                    "api_code": None
                }

            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "查询扫码状态失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            data = result.get("data")
            if not data:
                return {
                    "success": False,
                    "message": "查询扫码状态失败",
                    "error": "API返回数据为空",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            scan_code = data.get("code")
            scan_message = data.get("message", "")
            status_mapping = {
                0: "扫码登录成功",
                86038: "二维码已失效",
                86090: "二维码已扫码未确认",
                86101: "未扫码"
            }
            status_message = status_mapping.get(scan_code, f"未知状态码: {scan_code}")

            result_data = {
                "scan_code": scan_code,
                "scan_message": scan_message,
                "status_description": status_message,
                "url": data.get("url", ""),
                "refresh_token": data.get("refresh_token", ""),
                "timestamp": data.get("timestamp", 0)
            }

            # 登录成功时，将登录回调 URL 也返回，由调用方自行处理重定向
            if scan_code == 0:
                login_url = data.get("url", "")
                result_data["login_url"] = login_url
                # 注意：此时不提取 cookie，让调用方通过 session 获取完整 cookie

            return {
                "success": True,
                "message": status_message,
                "data": result_data,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "查询扫码状态失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "查询扫码状态失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "查询扫码状态失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "查询扫码状态过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def _extract_cookies_from_url(self, url: str) -> Dict[str, str]:
        """
        从URL中提取cookies参数

        Args:
            url: 包含cookies参数的URL

        Returns:
            包含cookies信息的字典
        """
        cookies = {}
        try:
            from urllib.parse import urlparse, parse_qs

            parsed_url = urlparse(url)
            query_params = parse_qs(parsed_url.query)

            # 提取关键cookies字段
            cookies_fields = ["DedeUserID", "DedeUserID__ckMd5", "SESSDATA", "bili_jct"]

            for field in cookies_fields:
                if field in query_params:
                    cookies[field] = query_params[field][0] if query_params[field] else ""

        except Exception:
            # 如果解析失败，返回空字典
            pass

        return cookies


class ImproveCookies:
    def __init__(self, headers: Dict[str, str], verify_ssl: bool = True):
        """完善浏览器headers"""
        self.headers = headers
        self.verify_ssl = verify_ssl

    def fetch_buvid3_and_bnut(self) -> Dict[str, Any]:
        """
        获取 buvid3 和 b_nut 认证信息（模拟 curl 行为）
        """
        try:
            # 使用与 curl -I "https://www.bilibili.com/" -A "awa" 完全一致的请求头
            headers = {
                'User-Agent': 'awa',  # 关键！与 curl 命令相同
                'Accept': '*/*',
                'Accept-Language': 'zh-CN,zh;q=0.9',
                'Connection': 'keep-alive',
            }
            # 发送 HEAD 请求，与 curl -I 一致
            response = Tools.get_http_session().head(
                'https://www.bilibili.com/',
                headers=headers,
                verify=False,  # 忽略证书验证
                timeout=30,
                allow_redirects=True  # 允许重定向，以便捕获所有 Set-Cookie
            )

            # 收集所有响应（包括重定向）中的 Set-Cookie
            cookies_dict = {}
            all_responses = [response] + response.history
            for resp in all_responses:
                set_cookie_headers = resp.headers.get('Set-Cookie', '')
                if set_cookie_headers:
                    # 可能包含多个 Set-Cookie，用逗号分隔（但注意有些 cookie 值内包含逗号，简单处理）
                    # 更稳妥：遍历 resp.cookies，但有时 resp.cookies 不完整
                    for cookie in resp.cookies:
                        cookies_dict[cookie.name] = cookie.value
                    # 同时尝试解析原始的 Set-Cookie 头
                    for part in set_cookie_headers.split(','):
                        if '=' in part:
                            key, value = part.split('=', 1)
                            key = key.strip()
                            value = value.split(';')[0].strip()
                            if key and value:
                                cookies_dict[key] = value

            # 检查必须字段
            required = ['buvid3', 'b_nut']
            missing = [k for k in required if k not in cookies_dict]
            if missing:
                return {
                    "success": False,
                    "message": "获取认证信息不完整",
                    "error": f"缺少: {', '.join(missing)}",
                    "status_code": response.status_code,
                    "available_cookies": list(cookies_dict.keys()),
                    "data": None
                }

            return {
                "success": True,
                "message": "认证信息获取成功",
                "data": {
                    "buvid3": cookies_dict['buvid3'],
                    "b_nut": cookies_dict['b_nut']
                },
                "status_code": response.status_code
            }

        except Exception as e:
            return {
                "success": False,
                "message": "获取认证信息失败",
                "error": str(e),
                "status_code": None,
                "data": None
            }

    def fetch_buvid3_info(self) -> Dict[str, Any]:
        """
        获取B站BUVID3信息

        Returns:
            包含BUVID3信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含buvid3等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 发送API请求获取buvid3
            response = Tools.get_http_session().get(
                url='https://api.bilibili.com/x/web-frontend/getbuvid',
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取BUVID3失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result or "buvid" not in result["data"]:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的buvid字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "BUVID3获取成功",
                "data": {
                    "buvid3": result["data"]["buvid"]
                },
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取BUVID3失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取BUVID3失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取BUVID3失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取BUVID3过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_buvid_info(self) -> Dict[str, Any]:
        try:
            response = Tools.get_http_session().get(
                url="https://api.bilibili.com/x/frontend/finger/spi",
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取buvid信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "data": None
                }
            result = response.json()
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code"),
                    "data": None
                }
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result,
                    "data": None
                }
            return {
                "success": True,
                "message": "buvid信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取buvid信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "data": None
            }


class BilibiliApiGeneric:
    """
    不登录也能用的B站API
    """

    def __init__(self, headers, verify_ssl: bool = True):
        self.headers = headers
        self.verify_ssl = verify_ssl

    def get_area_obj_list(self) -> Dict[str, Any]:
        """
        获取B站直播分区信息

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（分区信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            api_url = "https://api.live.bilibili.com/room/v1/Area/getList"

            # 发送API请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            data = response.json()

            # 验证API响应
            api_code = data.get("code", -1)
            if api_code != 0:
                error_msg = data.get("message") or data.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 检查核心数据结构
            if "data" not in data or not isinstance(data["data"], list):
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": "返回数据缺少分区列表",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            return {
                "success": True,
                "message": "获取分区信息成功",
                "data": data["data"],
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取分区信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_bilibili_user_card(self, mid: Union[int, str], photo: bool = False) -> Dict[str, Any]:
        """
        获取Bilibili用户名片信息

        Args:
            mid: 目标用户mid
            photo: 是否请求用户主页头图 (可选，默认为False)

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（用户信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not mid:
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": "用户MID不能为空",
                    "status_code": None,
                    "api_code": None
                }

            # API地址
            url = "https://api.bilibili.com/x/web-interface/card"

            # 请求参数
            params = {
                'mid': mid,
                'photo': 'true' if photo else 'false'
            }

            # 发送GET请求
            response = Tools.get_http_session().get(
                url,
                params=params,
                headers=self.headers,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            data = response.json()

            # 检查API返回状态
            api_code = data.get('code', -1)
            if api_code != 0:
                error_msg = data.get('message', '未知错误')
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 返回完整的API响应数据
            return {
                "success": True,
                "message": "获取用户信息成功",
                "data": data,  # 返回完整的API响应
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取用户信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_guard_list(self, roomid: Union[int, str], ruid: Union[int, str], page: int = 1,
                       page_size: int = 20, typ: Optional[int] = None,
                       include_total_list: bool = False) -> Dict[str, Any]:
        """
        获取直播间大航海成员列表

        Args:
            roomid: 直播间号
            ruid: 主播UID
            page: 页数（默认1）
            page_size: 页大小（默认20，最大30）
            typ: 排序方式（可选，3=按周，4=按月，5=按总航海亲密度）
            include_total_list: 是否获取并返回完整的大航海列表（默认为False）

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（大航海成员信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not roomid or not ruid:
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": "房间ID和主播UID不能为空",
                    "status_code": None,
                    "api_code": None
                }

            if page <= 0:
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": "页数必须大于0",
                    "status_code": None,
                    "api_code": None
                }

            # 限制page_size在有效范围内
            if page_size <= 0 or page_size > 30:
                page_size = 20  # 使用默认值

            # API配置
            api_url = "https://api.live.bilibili.com/xlive/app-room/v2/guardTab/topListNew"

            # 构建请求参数
            params = {
                "roomid": str(roomid),
                "ruid": str(ruid),
                "page": page,
                "page_size": page_size
            }

            # 添加可选的排序参数
            if typ in [3, 4, 5]:
                params["typ"] = typ

            # 发送API请求
            response = Tools.get_http_session().get(
                api_url,
                headers=self.headers,
                params=params,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 验证基本结构
            if not isinstance(result, dict) or "code" not in result:
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": "API返回无效的响应格式",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_data": result
                }

            # 检查API错误码
            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 验证数据格式
            if "data" not in result or not isinstance(result["data"], dict):
                return {
                    "success": False,
                    "message": "获取大航海列表失败",
                    "error": "API返回数据格式无效",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            data = result["data"]

            # 基础返回数据
            response_data = {
                "info": data.get("info", {}),  # 统计信息
                "top3": data.get("top3", []),  # 前三名
                "list": data.get("list", []),  # 当前页列表
                "total_info": {
                    "num": data.get("info", {}).get("num", 0),  # 总人数
                    "page": data.get("info", {}).get("page", 0),  # 总页数
                    "now": data.get("info", {}).get("now", 0)  # 当前页
                }
            }

            # 如果需要获取完整列表
            if include_total_list:
                total_list = self._get_complete_guard_list(roomid, ruid, typ)
                response_data["total_list"] = total_list

            return {
                "success": True,
                "message": "获取大航海列表成功",
                "data": response_data,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取大航海列表失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取大航海列表失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取大航海列表失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取大航海列表过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def _get_complete_guard_list(self, roomid: Union[int, str], ruid: Union[int, str],
                                 typ: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        获取完整的大航海成员列表（内部方法）

        Args:
            roomid: 直播间号
            ruid: 主播UID
            typ: 排序方式

        Returns:
            完整的大航海成员列表
        """
        complete_list = []
        page = 1

        while True:
            # 构建请求参数
            params = {
                "roomid": str(roomid),
                "ruid": str(ruid),
                "page": page,
                "page_size": 30  # 使用最大页大小
            }

            if typ in [3, 4, 5]:
                params["typ"] = typ

            try:
                # 发送API请求
                response = Tools.get_http_session().get(
                    "https://api.live.bilibili.com/xlive/app-room/v2/guardTab/topListNew",
                    headers=self.headers,
                    params=params,
                    timeout=10,
                    verify=self.verify_ssl
                )

                if response.status_code != 200:
                    break

                result = response.json()
                if result.get("code") != 0:
                    break

                data = result["data"]

                # 如果是第一页，包含top3
                if page == 1:
                    complete_list.extend(data.get("top3", []))

                # 添加当前页列表
                current_list = data.get("list", [])
                complete_list.extend(current_list)

                # 检查是否还有更多页
                info = data.get("info", {})
                total_pages = info.get("page", 0)
                if page >= total_pages or not current_list:
                    break

                page += 1

            except Exception:
                break

        return complete_list

    def get_live_user_info(self, uid: int) -> Dict[str, Any]:
        """
        获取主播信息

        Args:
            uid: 目标用户mid

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（主播信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not uid or uid <= 0:
                return {
                    "success": False,
                    "message": "获取主播信息失败",
                    "error": "用户ID无效",
                    "status_code": None,
                    "api_code": None
                }

            api_url = "https://api.live.bilibili.com/live_user/v1/Master/info"
            params = {
                "uid": uid
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=10
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取主播信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 根据B站API返回的状态码判断成功与否
            api_code = result.get("code", -1)
            if api_code == 0:
                return {
                    "success": True,
                    "message": "获取主播信息成功",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                # 提取错误信息
                error_msg = result.get("msg") or result.get("message", "未知错误")
                return {
                    "success": False,
                    "message": "获取主播信息失败",
                    "error": error_msg,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取主播信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取主播信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取主播信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取主播信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_anchor_common_areas(self, room_id: Union[str, int]) -> Dict[str, Any]:
        """
        获取主播常用分区信息

        参数:
            room_id: 直播间ID（整数或字符串）

        返回:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（分区列表）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not room_id:
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": "房间ID不能为空",
                    "status_code": None,
                    "api_code": None
                }

            # API配置
            api_url = "https://api.live.bilibili.com/room/v1/Area/getMyChooseArea"
            params = {"roomid": str(room_id)}

            # 发送API请求
            response = Tools.get_http_session().get(
                api_url,
                headers=self.headers,
                params=params,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 验证基本结构
            if not isinstance(result, dict) or "code" not in result:
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": "API返回无效的响应格式",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_data": result
                }

            # 检查API错误码
            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 验证数据格式
            if "data" not in result or not isinstance(result["data"], list):
                return {
                    "success": False,
                    "message": "获取分区信息失败",
                    "error": "API返回数据格式无效",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 验证分区数据
            for area in result["data"]:
                required_keys = {"id", "name", "parent_id", "parent_name"}
                if not required_keys.issubset(area.keys()):
                    return {
                        "success": False,
                        "message": "获取分区信息失败",
                        "error": "分区数据缺少必需字段",
                        "status_code": response.status_code,
                        "api_code": api_code,
                        "response_data": result
                    }

            return {
                "success": True,
                "message": "获取分区信息成功",
                "data": result["data"],
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取分区信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取分区信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_room_base_info(self, room_id: int) -> Dict[str, Any]:
        """
        获取直播间基本信息

        Args:
            room_id: 直播间短ID

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（直播间信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "房间ID无效",
                    "status_code": None,
                    "api_code": None
                }

            api_url = "https://api.live.bilibili.com/xlive/web-room/v1/index/getRoomBaseInfo"
            params = {
                "req_biz": "web_room_componet",
                "room_ids": room_id
            }

            # 发送API请求
            response = Tools.get_http_session().get(
                api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=15
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            data = response.json()

            # 验证API响应
            api_code = data.get("code", -1)
            if api_code != 0:
                error_msg = data.get("message") or data.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 提取房间信息
            by_room_ids = data.get("data", {}).get("by_room_ids", {})
            if not by_room_ids:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "未找到房间信息",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 返回第一个房间信息（即使多个也取第一个）
            room_info = next(iter(by_room_ids.values()), None)
            if not room_info:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "房间信息为空",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            return {
                "success": True,
                "message": "获取房间信息成功",
                "data": room_info,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取房间信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_room_info_old(self, mid: int) -> Dict[str, Any]:
        """
        通过B站UID查询直播间基础信息

        Args:
            mid: B站用户UID

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（直播间信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 参数验证
            if not isinstance(mid, int) or mid <= 0:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "mid 必须是正整数",
                    "status_code": None,
                    "api_code": None
                }

            api = "https://api.live.bilibili.com/room/v1/Room/getRoomInfoOld"
            params = {"mid": mid}

            # 发送请求
            response = Tools.get_http_session().get(
                url=api,
                headers=self.headers,
                params=params,
                timeout=5.0,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            try:
                data = response.json()
            except ValueError as e:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"解析API响应失败: {str(e)}",
                    "status_code": response.status_code,
                    "api_code": None
                }

            # 检查API返回状态码
            api_code = data.get("code", -1)
            if api_code != 0:
                error_msg = data.get("message") or data.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 检查数据是否存在
            result = data.get("data")
            if not result:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "API返回数据为空",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": data
                }

            # 确保返回完整字段结构
            room_info = {
                "roomStatus": result.get("roomStatus"),
                "roundStatus": result.get("roundStatus"),
                "liveStatus": result.get("liveStatus"),
                "url": result.get("url"),
                "title": result.get("title"),
                "cover": result.get("cover"),
                "online": result.get("online"),
                "roomid": result.get("roomid"),
                "broadcast_type": result.get("broadcast_type"),
                "online_hidden": result.get("online_hidden"),
                "link": result.get("link")  # 添加link字段
            }

            return {
                "success": True,
                "message": "获取房间信息成功",
                "data": room_info,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取房间信息过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_fans_members_rank(self, ruid: Union[int, str], page: int = 1,
                              page_size: int = 20, rank_type: Optional[int] = None,
                              include_total_list: bool = False) -> Dict[str, Any]:
        """
        获取粉丝团成员排名

        Args:
            ruid: 主播UID
            page: 页数（默认1）
            page_size: 每页返回数量（默认20，最大30）
            rank_type: 排序方式（1=按粉丝牌亮着的成员亲密度，2=按没上过舰的成员亲密度）
            include_total_list: 是否获取并返回完整的粉丝团成员列表（默认为False）

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（粉丝团成员信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not ruid:
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": "主播UID不能为空",
                    "status_code": None,
                    "api_code": None
                }

            if page <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": "页数必须大于0",
                    "status_code": None,
                    "api_code": None
                }

            # 限制page_size在有效范围内
            if page_size <= 0 or page_size > 30:
                page_size = 20  # 使用默认值

            # API配置
            api_url = "https://api.live.bilibili.com/xlive/general-interface/v1/rank/getFansMembersRank"

            # 构建请求参数
            params = {
                "ruid": str(ruid),
                "page": page,
                "page_size": page_size
            }

            # 添加排序参数
            if rank_type in [1, 2]:
                params["rank_type"] = rank_type
                # 当rank_type=2时需要ts参数
                if rank_type == 2:
                    params["ts"] = int(time.time() * 1000)  # 13位时间戳

            # 发送API请求
            response = Tools.get_http_session().get(
                api_url,
                headers=self.headers,
                params=params,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 验证基本结构
            if not isinstance(result, dict) or "code" not in result:
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": "API返回无效的响应格式",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_data": result
                }

            # 检查API错误码
            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 验证数据格式
            if "data" not in result or not isinstance(result["data"], dict):
                return {
                    "success": False,
                    "message": "获取粉丝团成员失败",
                    "error": "API返回数据格式无效",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            data = result["data"]

            # 基础返回数据
            response_data = {
                "item": data.get("item", []),  # 粉丝团成员列表
                "num": data.get("num", 0),  # 粉丝团成员总数
                "medal_status": data.get("medal_status", 0),  # 粉丝牌状态
                "page_info": {
                    "current_page": page,
                    "page_size": page_size,
                    "total_members": data.get("num", 0)
                }
            }

            # 如果需要获取完整列表
            if include_total_list:
                total_list = self._get_complete_fans_list(ruid, rank_type)
                response_data["total_list"] = total_list

            return {
                "success": True,
                "message": "获取粉丝团成员成功",
                "data": response_data,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取粉丝团成员失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取粉丝团成员失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取粉丝团成员失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取粉丝团成员过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def _get_complete_fans_list(self, ruid: Union[int, str],
                                rank_type: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        获取完整的粉丝团成员列表（内部方法）

        Args:
            ruid: 主播UID
            rank_type: 排序方式

        Returns:
            完整的粉丝团成员列表
        """
        complete_list = []
        page = 1

        while True:
            # 构建请求参数
            params = {
                "ruid": str(ruid),
                "page": page,
                "page_size": 30  # 使用最大页大小
            }

            # 添加排序参数
            if rank_type in [1, 2]:
                params["rank_type"] = rank_type
                if rank_type == 2:
                    params["ts"] = int(time.time() * 1000)

            try:
                # 发送API请求
                response = Tools.get_http_session().get(
                    "https://api.live.bilibili.com/xlive/general-interface/v1/rank/getFansMembersRank",
                    headers=self.headers,
                    params=params,
                    timeout=10,
                    verify=self.verify_ssl
                )

                if response.status_code != 200:
                    break

                result = response.json()
                if result.get("code") != 0:
                    break

                data = result["data"]
                current_list = data.get("item", [])
                complete_list.extend(current_list)

                # 检查是否还有更多页
                total_members = data.get("num", 0)
                if not current_list or len(complete_list) >= total_members:
                    break

                page += 1

            except Exception:
                break

        return complete_list

    def get_user_relation_stat(self, vmid: Union[int, str]) -> Dict[str, Any]:
        """
        获取用户关注数和粉丝数统计

        Args:
            vmid: 用户MID

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（关注粉丝统计信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 验证输入参数
            if not vmid:
                return {
                    "success": False,
                    "message": "获取用户关系统计失败",
                    "error": "用户MID不能为空",
                    "status_code": None,
                    "api_code": None
                }

            # API配置
            api_url = "https://api.bilibili.com/x/relation/stat"

            # 构建请求参数
            params = {
                "vmid": str(vmid)
            }

            # 发送API请求
            response = Tools.get_http_session().get(
                api_url,
                headers=self.headers,
                params=params,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取用户关系统计失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 验证基本结构
            if not isinstance(result, dict) or "code" not in result:
                return {
                    "success": False,
                    "message": "获取用户关系统计失败",
                    "error": "API返回无效的响应格式",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_data": result
                }

            # 检查API错误码
            api_code = result.get("code", -1)
            if api_code != 0:
                error_msg = result.get("message") or result.get("msg") or "未知错误"
                return {
                    "success": False,
                    "message": "获取用户关系统计失败",
                    "error": f"API错误: {error_msg}",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            # 验证数据格式
            if "data" not in result or not isinstance(result["data"], dict):
                return {
                    "success": False,
                    "message": "获取用户关系统计失败",
                    "error": "API返回数据格式无效",
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

            data = result["data"]

            # 提取关键信息
            response_data = {
                "mid": data.get("mid"),  # 用户MID
                "following": data.get("following", 0),  # 关注数
                "follower": data.get("follower", 0),  # 粉丝数
                "black": data.get("black", 0),  # 黑名单数
                "whisper": data.get("whisper", 0),  # 悄悄关注数
                "raw_data": data  # 原始数据
            }

            return {
                "success": True,
                "message": "获取用户关系统计成功",
                "data": response_data,
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取用户关系统计失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取用户关系统计失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取用户关系统计失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取用户关系统计过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }


class BilibiliSpecialApiManager:
    """
    B站需要登陆的API管理器，用于获取直播间相关状态信息。

    特性：
    - 自动从Cookie中解析必要认证信息
    - 支持SSL验证配置
    - 提供直播间状态信息获取功能
    - 统一的错误处理和响应格式
    """

    def __init__(self, headers: Dict[str, str], verify_ssl: bool = True):
        """
        初始化管理器

        Args:
            headers: 包含Cookie等认证信息的请求头字典
            verify_ssl: 是否验证SSL证书（默认True，生产环境建议开启）
        """
        self.headers = headers.copy()  # 避免修改原始headers
        self.verify_ssl = verify_ssl
        self.initialization_result = self._initialize_manager()

    def _initialize_manager(self) -> Dict[str, Any]:
        """
        初始化管理器的内部实现

        Returns:
            包含初始化结果的字典
        """
        try:
            # 解析Cookie
            if "cookie" not in self.headers:
                return {
                    "success": False,
                    "message": "初始化失败",
                    "error": "请求头中缺少cookie字段"
                }

            self.cookie = self.headers["cookie"]
            self.cookies = Tools.parse_cookie(self.cookie)

            # 提取必要字段
            required_fields = ["DedeUserID"]
            missing_fields = [field for field in required_fields if field not in self.cookies]
            if missing_fields:
                return {
                    "success": False,
                    "message": "初始化失败",
                    "error": f"Cookie中缺少必要字段: {', '.join(missing_fields)}"
                }

            self.user_id = self.cookies["DedeUserID"]

            return {
                "success": True,
                "message": "直播间信息管理器初始化成功",
                "data": {
                    "user_id": self.user_id
                }
            }

        except Exception as e:
            return {
                "success": False,
                "message": "初始化过程中发生异常",
                "error": str(e)
            }

    def get_live_stream_info(self, room_id: int) -> Dict[str, Any]:
        """
        获取直播间推流信息

        Args:
            room_id: 直播间房间ID,必须和 cookie 对应

        Returns:
            包含推流信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含推流地址等信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取推流信息失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 检查房间ID是否有效
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取推流信息失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/live_stream/v1/StreamList/get_stream_by_roomId"
            params = {"room_id": room_id}

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取推流信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "推流信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取推流信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取推流信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取推流信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取推流信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_nav_info(self) -> Dict[str, Any]:
        """
        获取导航栏用户信息（需要登录）

        Returns:
            包含用户信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含用户信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.bilibili.com/x/web-interface/nav"

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查用户是否已登录
            if not result.get("data", {}).get("isLogin", False):
                return {
                    "success": False,
                    "message": "获取用户信息失败",
                    "error": "用户未登录",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "用户信息获取成功",
                "data": result.get("data", {}),
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取用户信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取用户信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_reserve_list(self) -> Dict[str, Any]:
        """
        获取用户直播预约列表

        Returns:
            包含预约列表结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含预约列表）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取预约列表失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v2/schedule/GetReserveList"

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取预约列表失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 成功返回 - 处理list为None的情况
            list_data = result.get("data", {}).get("list")
            if list_data is None:
                # 当list为None时，转换为空列表
                list_data = []

            return {
                "success": True,
                "message": "预约列表获取成功",
                "data": {
                    "list": list_data,
                    "full_response": result  # 包含完整的API响应
                },
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取预约列表失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取预约列表失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取预约列表失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取预约列表过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_room_highlight_info(self) -> Dict[str, Any]:
        """
        获取直播间高亮状态信息，包括房间ID

        Returns:
            包含房间信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含room_id等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/app-blink/v1/highlight/getRoomHighlightState"

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取房间信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result or "room_id" not in result["data"]:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的房间信息字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "房间信息获取成功",
                "data": {
                    "room_id": result["data"]["room_id"],
                    "highlight_info": result["data"]  # 包含所有高亮状态信息
                },
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取房间信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取房间信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_room_news(self, uid: int, room_id: int) -> Dict[str, Any]:
        """
        获取直播间公告信息

        Args:
            uid: 用户id
            room_id: 直播间ID

        Returns:
            包含公告信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含公告内容等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取直播间公告失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 检查房间ID是否有效
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取直播间公告失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/app-blink/v1/index/getRoomNews"
            params = {
                'room_id': room_id,
                'uid': uid
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取直播间公告失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "直播间公告获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取直播间公告失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取直播间公告失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取直播间公告失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取直播间公告过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_medal_wall(self, target_id: int) -> Dict[str, Any]:
        """
        获取指定用户的所有粉丝勋章信息（最多200个）

        Args:
            target_id: 目标用户ID

        Returns:
            包含粉丝勋章信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含勋章列表等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取粉丝勋章墙失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 检查目标ID是否有效
            if not target_id or target_id <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝勋章墙失败",
                    "error": "目标用户ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/web-ucenter/user/MedalWall"
            params = {
                'target_id': target_id
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取粉丝勋章墙失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "粉丝勋章墙获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取粉丝勋章墙失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取粉丝勋章墙失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取粉丝勋章墙失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取粉丝勋章墙过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_user_medal_info(self, uid: int, up_uid: int) -> Dict[str, Any]:
        """
        获取用户与特定主播的粉丝勋章详细信息

        Args:
            uid: 用户ID
            up_uid: 主播用户ID

        Returns:
            包含粉丝勋章详细信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含勋章详情等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取粉丝勋章信息失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 检查参数是否有效
            if not uid or uid <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝勋章信息失败",
                    "error": "用户ID无效",
                    "status_code": None
                }

            if not up_uid or up_uid <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝勋章信息失败",
                    "error": "主播用户ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v1/fansMedal/user_medal_info"
            params = {
                'uid': uid,
                'up_uid': up_uid
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取粉丝勋章信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "粉丝勋章信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取粉丝勋章信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取粉丝勋章信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取粉丝勋章信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取粉丝勋章信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_medal_panel(self, page: int = 1, page_size: int = 10, room_id: Optional[int] = None,
                        target_id: Optional[int] = None, get_all_pages: bool = False) -> Dict[str, Any]:
        """
        获取用户粉丝勋章面板信息

        Args:
            page: 页码（默认1）
            page_size: 每页数量（默认10）
            room_id: 房间ID
            target_id: 房间主播UID
            get_all_pages: 是否获取全部页数据（默认False）

        Returns:
            包含粉丝勋章面板信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含勋章列表等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取粉丝勋章面板失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 设置默认目标ID
            if target_id is None:
                target_id = int(self.user_id)

            # 检查参数有效性
            if page <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝勋章面板失败",
                    "error": "页码必须大于0",
                    "status_code": None
                }

            if page_size <= 0 or page_size > 50:
                return {
                    "success": False,
                    "message": "获取粉丝勋章面板失败",
                    "error": "每页数量必须在1-50之间",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v1/fansMedal/panel"
            params = {
                'page': page,
                'page_size': page_size
            }

            # 添加可选参数
            if room_id:
                params['room_id'] = room_id
            if target_id:
                params['target_id'] = target_id

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取粉丝勋章面板失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            data = result["data"]

            # 如果需要获取全部页数据
            if get_all_pages:
                all_pages_data = self._get_all_pages_medal_data(
                    initial_data=data,
                    room_id=room_id,
                    target_id=target_id,
                    page_size=page_size
                )

                if not all_pages_data["success"]:
                    return all_pages_data

                data = all_pages_data["data"]

            # 成功返回
            return {
                "success": True,
                "message": "粉丝勋章面板获取成功",
                "data": data,
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取粉丝勋章面板失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取粉丝勋章面板失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取粉丝勋章面板失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取粉丝勋章面板过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def _get_all_pages_medal_data(self, initial_data: Dict[str, Any], room_id: Optional[int] = None,
                                  target_id: Optional[int] = None, page_size: int = 10) -> Dict[str, Any]:
        """
        获取所有页的勋章数据

        Args:
            initial_data: 第一页的数据
            room_id: 房间ID
            target_id: 目标用户ID
            page_size: 每页数量

        Returns:
            包含所有页数据的字典
        """
        try:
            page_info = initial_data.get("page_info", {})
            total_pages = page_info.get("total_page", 1)
            current_page = page_info.get("current_page", 1)

            # 如果只有一页，直接返回
            if total_pages <= 1:
                return {
                    "success": True,
                    "message": "已获取所有页数据",
                    "data": initial_data
                }

            all_list_data = initial_data.get("list", [])
            all_special_list_data = initial_data.get("special_list", [])

            # 从第二页开始获取
            for page in range(2, total_pages + 1):

                # 构建API请求
                api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v1/fansMedal/panel"
                params = {
                    'page': page,
                    'page_size': page_size
                }

                # 添加可选参数
                if room_id:
                    params['room_id'] = room_id
                if target_id:
                    params['target_id'] = target_id

                # 发送请求
                response = Tools.get_http_session().get(
                    url=api_url,
                    headers=self.headers,
                    params=params,
                    verify=self.verify_ssl,
                    timeout=30
                )

                # 检查HTTP状态码
                if response.status_code != 200:
                    return {
                        "success": False,
                        "message": f"获取第 {page} 页数据失败",
                        "error": f"HTTP错误: {response.status_code}",
                        "status_code": response.status_code
                    }

                # 解析响应
                result = response.json()

                # 检查B站API返回状态
                if result.get("code") != 0:
                    return {
                        "success": False,
                        "message": f"获取第 {page} 页数据失败",
                        "error": result.get("message", "未知错误"),
                        "status_code": response.status_code,
                        "api_code": result.get("code")
                    }

                page_data = result.get("data", {})

                # 合并数据
                all_list_data.extend(page_data.get("list", []))
                # 特殊列表通常只有第一页有，但为了完整性也合并
                if page == 2:  # 只在第二页合并特殊列表，避免重复
                    all_special_list_data.extend(page_data.get("special_list", []))

                # 添加小延迟，避免请求过快
                import time
                time.sleep(0.5)

            # 更新数据
            initial_data["list"] = all_list_data
            if all_special_list_data:
                initial_data["special_list"] = all_special_list_data

            # 更新分页信息
            initial_data["page_info"] = {
                "number": len(all_list_data),
                "current_page": 1,
                "has_more": False,
                "next_page": None,
                "next_light_status": page_info.get("next_light_status", 0),
                "total_page": 1,
                "is_all_pages": True,  # 标记为已获取所有页
                "original_total_pages": total_pages
            }

            return {
                "success": True,
                "message": f"成功获取所有 {total_pages} 页数据",
                "data": initial_data
            }

        except Exception as e:
            return {
                "success": False,
                "message": "获取所有页数据过程中发生错误",
                "error": str(e)
            }

    def get_room_emoticons(self, room_id: int, platform: str = "pc") -> Dict[str, Any]:
        """
        获取直播间表情包信息

        Args:
            room_id: 直播间ID（长号）
            platform: 平台类型，可选值：pc, android, ios（默认：pc）

        Returns:
            包含表情包信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含表情包列表等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取直播间表情包失败",
                    "error": "管理器未正确初始化",
                    "status_code": None
                }

            # 检查房间ID是否有效
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取直播间表情包失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            # 验证平台参数
            valid_platforms = ["pc", "android", "ios"]
            if platform not in valid_platforms:
                return {
                    "success": False,
                    "message": "获取直播间表情包失败",
                    "error": f"平台参数无效，必须是: {', '.join(valid_platforms)}",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/web-ucenter/v2/emoticon/GetEmoticons"
            params = {
                'room_id': room_id,
                'platform': platform
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取直播间表情包失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 处理表情包数据，确保list字段不为None
            emoticon_data = result.get("data", {})
            if "data" in emoticon_data and emoticon_data["data"] is None:
                emoticon_data["data"] = []

            # 成功返回
            return {
                "success": True,
                "message": "直播间表情包获取成功",
                "data": emoticon_data,
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取直播间表情包失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取直播间表情包失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取直播间表情包失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取直播间表情包过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }


class BilibiliCSRFAuthenticator:
    """
    B站CSRF认证管理器，用于处理需要CSRF令牌的API请求。

    该类专门用于B站直播相关的CSRF认证操作，特别是直播公告的更新。
    自动从Cookie中提取必要的认证信息，并提供简化的API调用接口。

    特性：
    - 自动从Cookie中解析CSRF令牌（bili_jct）
    - 自动提取用户ID（DedeUserID）
    - 支持SSL验证配置
    - 提供直播公告更新功能
    - 统一的错误处理和响应格式
    """

    def __init__(self, headers: Dict[str, str], verify_ssl: bool = True):
        """
        初始化CSRF认证管理器

        Args:
            headers: 包含Cookie等认证信息的请求头字典
            verify_ssl: 是否验证SSL证书（默认True，生产环境建议开启）

        Returns:
            包含操作结果的字典，包含以下键：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（如认证器实例）
            - error: 失败时的错误信息
        """
        self.headers = headers.copy()  # 避免修改原始headers
        self.verify_ssl = verify_ssl
        self.initialization_result = self._initialize_authenticator()

    def _initialize_authenticator(self) -> Dict[str, Any]:
        """
        初始化认证器的内部实现

        Returns:
            包含初始化结果的字典
        """
        try:
            # 解析Cookie
            if "cookie" not in self.headers:
                return {
                    "success": False,
                    "message": "初始化失败",
                    "error": "请求头中缺少cookie字段"
                }

            self.cookie = self.headers["cookie"]
            self.cookies = Tools.parse_cookie(self.cookie)

            # 提取必要字段
            required_fields = ["bili_jct", "DedeUserID"]
            missing_fields = [field for field in required_fields if field not in self.cookies]
            if missing_fields:
                return {
                    "success": False,
                    "message": "初始化失败",
                    "error": f"Cookie中缺少必要字段: {', '.join(missing_fields)}"
                }

            self.user_id = self.cookies["DedeUserID"]
            self.csrf = self.cookies["bili_jct"]
            # 新增：提取 buvid3
            self.buvid3 = self.cookies.get("buvid3", "")

            return {
                "success": True,
                "message": "认证器初始化成功",
                "data": {
                    "user_id": self.user_id,
                    "csrf_token": self.csrf
                }
            }

        except Exception as e:
            return {
                "success": False,
                "message": "初始化过程中发生异常",
                "error": str(e)
            }

    def validate_csrf_token(self) -> Dict[str, Any]:
        """
        验证CSRF令牌是否有效

        Returns:
            包含验证结果的字典：
            - success: 验证是否成功
            - valid: CSRF令牌是否有效
            - message: 结果描述信息
        """
        if not self.initialization_result["success"]:
            return {
                "success": False,
                "valid": False,
                "message": "认证器未正确初始化"
            }

        is_valid = bool(self.csrf and len(self.csrf) == 32)

        return {
            "success": True,
            "valid": is_valid,
            "message": "CSRF令牌有效" if is_valid else "CSRF令牌无效"
        }

    def get_user_info(self) -> Dict[str, Any]:
        """
        获取用户基本信息

        Returns:
            包含用户信息的字典：
            - success: 操作是否成功
            - data: 用户信息字典（包含user_id, csrf_token, has_valid_csrf）
            - message: 结果描述信息
        """
        if not self.initialization_result["success"]:
            return {
                "success": False,
                "message": "无法获取用户信息，认证器未正确初始化",
                "error": self.initialization_result.get("error", "未知错误")
            }

        validation_result = self.validate_csrf_token()

        return {
            "success": True,
            "data": {
                "user_id": self.user_id,
                "csrf_token": self.csrf,
                "has_valid_csrf": validation_result["valid"]
            },
            "message": "用户信息获取成功"
        }

    def cancel_reserve(self, sid: int, from_value: int = 13) -> Dict[str, Any]:
        """
        取消直播预约

        Args:
            sid: 预约活动ID
            from_value: 来源标识（默认13）

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功（基于API返回的code）
            - message: 结果描述信息
            - data: API返回的完整数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: API返回的code
        """
        # 检查认证器是否正常初始化
        if not self.initialization_result["success"]:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": "认证器未正确初始化",
                "status_code": None,
                "api_code": None,
                "data": None
            }

        # 检查CSRF token
        if not self.csrf:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": "缺少bili_jct值，无法进行身份验证",
                "status_code": None,
                "api_code": None,
                "data": None
            }

        # 检查sid参数
        if not sid or sid <= 0:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": "无效的预约活动ID",
                "status_code": None,
                "api_code": None,
                "data": None
            }

        try:
            # 生成随机visit_id (12位字母数字)
            visit_id = ''.join(random.choices(string.ascii_lowercase + string.digits, k=12))

            # 构造请求参数
            payload = {
                "sid": sid,
                "from": from_value,
                "csrf_token": self.csrf,
                "csrf": self.csrf,
                "visit_id": visit_id
            }

            # 发送POST请求
            response = Tools.get_http_session().post(
                url="https://api.live.bilibili.com/xlive/app-ucenter/v2/schedule/CancelReserve",
                headers=self.headers,
                data=payload,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "取消预约失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 根据API返回的code判断操作是否成功
            api_code = result.get("code", -1)
            is_success = (api_code == 0)

            return {
                "success": is_success,
                "message": result.get("message", "操作完成"),
                "data": result,
                "error": None if is_success else result.get("message", "未知错误"),
                "status_code": response.status_code,
                "api_code": api_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None,
                "data": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None,
                "data": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None,
                "data": None
            }
        except json.JSONDecodeError as e:
            return {
                "success": False,
                "message": "取消预约失败",
                "error": f"解析响应失败: {str(e)}",
                "status_code": None,
                "api_code": None,
                "data": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "取消预约过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None,
                "data": None
            }

    def change_room_area(self, room_id: int, area_id: int) -> Dict[str, Any]:
        """
        更改直播分区

        Args:
            room_id: 直播间ID
            area_id: 二级分区ID

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（如sub_session_key）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的code
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "更改分区失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 构建API请求
            api = "https://api.live.bilibili.com/xlive/app-blink/v2/room/AnchorChangeRoomArea"
            headers = self.headers.copy()
            csrf = self.csrf

            params = {
                "platform": "pc",
                "room_id": room_id,
                "area_id": area_id,
                "csrf": csrf,
                "csrf_token": csrf,
            }

            # 发送请求
            response = Tools.get_http_session().post(
                url=api,
                headers=headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "更改分区失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()
            api_code = result.get("code", -1)

            # 根据API返回的code判断操作结果
            if api_code == 0:
                return {
                    "success": True,
                    "message": "分区更改成功",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                error_message = result.get("message", "未知错误")
                return {
                    "success": False,
                    "message": f"分区更改失败: {error_message}",
                    "error": error_message,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "更改分区失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "更改分区失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "更改分区失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "更改分区过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def change_room_news(self, room_id: int, content: str) -> Dict[str, Any]:
        """
        更新直播公告

        Args:
            room_id: 直播间ID
            content: 公告内容

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（API返回的data字段）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "更新直播公告失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 验证输入参数
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "更新直播公告失败",
                    "error": "直播间ID无效",
                    "status_code": None
                }

            if not content or len(content.strip()) == 0:
                return {
                    "success": False,
                    "message": "更新直播公告失败",
                    "error": "公告内容不能为空",
                    "status_code": None
                }

            headers = self.headers.copy()
            csrf = self.csrf

            api = "https://api.live.bilibili.com/xlive/app-blink/v1/index/updateRoomNews"
            updateRoomNews_data = {
                'room_id': room_id,
                'uid': self.cookies["DedeUserID"],
                'content': content,
                'csrf_token': csrf,
                'csrf': csrf
            }

            # 发送请求
            response = Tools.get_http_session().post(
                verify=self.verify_ssl,
                url=api,
                headers=headers,
                data=updateRoomNews_data,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "更新直播公告失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 成功返回
            return {
                "success": True,
                "message": "直播公告更新成功",
                "data": result.get("data", {}),
                "status_code": response.status_code,
                "api_response": result  # 包含完整的API响应
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "更新直播公告失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "更新直播公告失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "更新直播公告失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "更新直播公告过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def change_room_title(self, room_id: int, title: str) -> Dict[str, Any]:
        """
        更新直播标题

        Args:
            room_id: 直播间ID
            title: 新的直播标题

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的状态码
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "更改标题失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 验证输入参数
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "更改标题失败",
                    "error": "房间ID无效",
                    "status_code": None,
                    "api_code": None
                }

            if not title or len(title.strip()) == 0:
                return {
                    "success": False,
                    "message": "更改标题失败",
                    "error": "标题不能为空",
                    "status_code": None,
                    "api_code": None
                }

            # 准备请求参数
            headers = self.headers.copy()
            csrf = self.csrf
            api_url = "https://api.live.bilibili.com/room/v1/Room/update"
            data = {
                'room_id': room_id,
                'title': title,
                'csrf_token': csrf,
                'csrf': csrf
            }

            # 发送请求
            response = Tools.get_http_session().post(
                url=api_url,
                headers=headers,
                data=data,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "更改标题失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 根据B站API返回的状态码判断成功与否
            api_code = result.get("code", -1)
            if api_code == 0:
                return {
                    "success": True,
                    "message": "标题更改成功",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                # 提取错误信息
                error_msg = result.get("msg") or result.get("message", "未知错误")
                return {
                    "success": False,
                    "message": "标题更改失败",
                    "error": error_msg,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "更改标题失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "更改标题失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "更改标题失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "更改标题过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def create_live_room(self) -> Dict[str, Any]:
        """
        开通直播间（创建直播间房间）

        Returns:
            包含开通结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含room_id等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
            - api_code: B站API返回的错误码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "开通直播间失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 检查必要的CSRF token
            if not self.csrf:
                return {
                    "success": False,
                    "message": "开通直播间失败",
                    "error": "缺少bili_jct值，无法进行CSRF验证",
                    "status_code": None,
                    "api_code": None
                }

            api_url = "https://api.live.bilibili.com/xlive/app-blink/v1/preLive/CreateRoom"

            # 准备请求数据
            data = {
                "platform": "web",
                "visit_id": "",
                "csrf": self.csrf,
                "csrf_token": self.csrf,
            }

            # 发送POST请求
            response = Tools.get_http_session().post(
                url=api_url,
                data=data,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "开通直播间失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析JSON响应
            result = response.json()

            # 处理已知的成功和失败情况
            api_code = result.get("code", 0)

            # 成功情况
            if api_code == 0:
                return {
                    "success": True,
                    "message": "直播间开通成功",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }

            # 已知的失败情况
            elif api_code == 1531193016:  # 已经创建过直播间
                return {
                    "success": True,  # 虽然API返回错误码，但从业务角度看是成功的（已存在）
                    "message": "直播间已存在",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }

            # 其他失败情况
            else:
                return {
                    "success": False,
                    "message": "开通直播间失败",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "开通直播间失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "开通直播间失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "开通直播间失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "开通直播间过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def create_reserve(self, title: str, live_plan_start_time: int, create_dynamic: bool = False,
                       business_type: int = 10) -> Dict[str, Any]:
        """
        创建直播预约

        Args:
            title: 预约标题
            live_plan_start_time: 直播计划开始时间(Unix时间戳)
            create_dynamic: 是否同步发布动态(默认False)
            business_type: 业务类型(默认10)

        Returns:
            包含预约结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含sid等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的code
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "创建预约失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 验证必要参数
            if not self.csrf:
                return {
                    "success": False,
                    "message": "创建预约失败",
                    "error": "缺少bili_jct参数，无法获取csrf token",
                    "status_code": None,
                    "api_code": None
                }

            if not title or not live_plan_start_time:
                return {
                    "success": False,
                    "message": "创建预约失败",
                    "error": "标题和开始时间为必填参数",
                    "status_code": None,
                    "api_code": None
                }

            # 生成随机visit_id (16位字母数字组合)
            visit_id = ''.join(random.choices(string.ascii_lowercase + string.digits, k=16))

            # 构建请求负载
            payload = {
                "title": title,
                "type": "2",  # 固定值
                "from": "23",  # 固定值
                "create_dynamic": "1" if create_dynamic else "0",
                "live_plan_start_time": str(live_plan_start_time),
                "business_type": str(business_type),
                "csrf_token": self.csrf,
                "csrf": self.csrf,
                "visit_id": visit_id
            }

            api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v2/schedule/CreateReserve"

            response = Tools.get_http_session().post(
                verify=self.verify_ssl,
                url=api_url,
                headers=self.headers,
                data=payload,
                timeout=10
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "创建预约失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 根据B站API返回的code判断是否成功
            api_code = result.get("code", -1)
            if api_code == 0:
                # 成功创建预约
                return {
                    "success": True,
                    "message": "预约创建成功",
                    "data": {
                        "sid": result.get("data", {}).get("sid"),
                        "api_response": result
                    },
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                # 预约创建失败
                error_message = result.get("message", "未知错误")
                common_errors = {
                    75876: "已超出预约发起上限",
                    75882: "发起直播预约开播时间不可早于当前时间后5分钟",
                    10016: "创建预约失败"
                }

                # 使用预定义的错误消息或API返回的消息
                if api_code in common_errors:
                    error_message = common_errors[api_code]

                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": error_message,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "api_response": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "创建预约失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "创建预约失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "创建预约失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "创建预约过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def get_dynamic(self, host_mid: int, all: bool = False) -> Dict[str, Any]:
        """
        获取用户动态列表

        Args:
            host_mid: 用户ID
            all: 是否获取全部动态（分页获取）

        Returns:
            包含动态列表的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的动态数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取动态列表失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 检查用户ID是否有效
            if not host_mid or host_mid <= 0:
                return {
                    "success": False,
                    "message": "获取动态列表失败",
                    "error": "用户ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.bilibili.com/x/polymer/web-dynamic/v1/feed/space"
            params = {
                "offset": "",
                "host_mid": host_mid
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取动态列表失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result or "items" not in result["data"]:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 获取动态数据
            dynamics = result["data"]["items"]

            # 如果需要获取全部动态，则继续分页请求
            if all and result["data"].get("has_more", False):
                while result["data"].get("has_more", False):
                    params["offset"] = result["data"].get("offset", "")

                    # 发送分页请求
                    response = Tools.get_http_session().get(
                        url=api_url,
                        headers=self.headers,
                        params=params,
                        verify=self.verify_ssl,
                        timeout=30
                    )

                    # 检查HTTP状态码
                    if response.status_code != 200:
                        break

                    # 解析响应
                    result = response.json()

                    # 检查B站API返回状态
                    if result.get("code") != 0:
                        break

                    # 检查数据是否存在
                    if "data" not in result or "items" not in result["data"]:
                        break

                    # 添加新获取的动态
                    for item in result["data"]["items"]:
                        if item not in dynamics:
                            dynamics.append(item)

            # 成功返回
            return {
                "success": True,
                "message": "动态列表获取成功",
                "data": dynamics,
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取动态列表失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取动态列表失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取动态列表失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取动态列表过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_emoticons(self, room_id: int) -> Dict[str, Any]:
        """
        获取直播间表情列表

        Args:
            room_id: 直播间ID

        Returns:
            包含表情列表的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（表情列表）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取表情列表失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 检查房间ID是否有效
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "获取表情列表失败",
                    "error": "房间ID无效",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/web-ucenter/v2/emoticon/GetEmoticons"
            params = {
                "platform": "pc",
                "room_id": room_id
            }

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                params=params,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取表情列表失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result or "data" not in result["data"]:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "表情列表获取成功",
                "data": result["data"]["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取表情列表失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取表情列表失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取表情列表失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取表情列表过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_fans_members_rank(self, uid: int) -> Dict[str, Any]:
        """
        获取指定用户的粉丝团成员列表

        Args:
            uid: 要查询的B站用户UID

        Returns:
            包含查询结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的粉丝团成员列表数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
            - total_count: 总成员数量（成功时）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取粉丝团成员列表失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 验证UID参数
            if not uid or uid <= 0:
                return {
                    "success": False,
                    "message": "获取粉丝团成员列表失败",
                    "error": "无效的用户UID",
                    "status_code": None
                }

            api_url = "https://api.live.bilibili.com/xlive/general-interface/v1/rank/getFansMembersRank"
            headers = self.headers
            page = 1
            fans_members = []
            has_more_data = True
            max_retries = 3

            while has_more_data:
                params = {
                    "ruid": uid,
                    "page": page,
                    "page_size": 30,
                }

                # 添加重试机制
                for attempt in range(max_retries):
                    try:
                        response = Tools.get_http_session().get(
                            api_url,
                            headers=headers,
                            params=params,
                            verify=self.verify_ssl,
                            timeout=30
                        )

                        # 检查HTTP状态码
                        if response.status_code != 200:
                            if attempt < max_retries - 1:
                                time.sleep(2)  # 等待后重试
                                continue
                            else:
                                return {
                                    "success": False,
                                    "message": "获取粉丝团成员列表失败",
                                    "error": f"HTTP错误: {response.status_code}",
                                    "status_code": response.status_code
                                }

                        result = response.json()

                        # 检查API返回状态
                        if result.get("code") != 0:
                            return {
                                "success": False,
                                "message": "B站API返回错误",
                                "error": result.get("message", "未知错误"),
                                "status_code": response.status_code,
                                "api_code": result.get("code")
                            }

                        # 处理数据
                        current_page_items = result["data"].get("item", [])
                        if current_page_items:
                            fans_members.extend(current_page_items)
                            page += 1
                        else:
                            has_more_data = False

                        break  # 成功获取数据，跳出重试循环

                    except requests.exceptions.Timeout:
                        if attempt < max_retries - 1:
                            time.sleep(5)  # 超时后等待5秒重试
                            continue
                        else:
                            return {
                                "success": False,
                                "message": "获取粉丝团成员列表失败",
                                "error": "请求超时",
                                "status_code": None
                            }
                    except requests.exceptions.RequestException as e:
                        if attempt < max_retries - 1:
                            time.sleep(5)  # 网络错误后等待5秒重试
                            continue
                        else:
                            return {
                                "success": False,
                                "message": "获取粉丝团成员列表失败",
                                "error": f"网络请求异常: {str(e)}",
                                "status_code": None
                            }

            # 成功返回
            return {
                "success": True,
                "message": "粉丝团成员列表获取成功",
                "data": fans_members,
                "total_count": len(fans_members),
                "status_code": 200
            }

        except Exception as e:
            return {
                "success": False,
                "message": "获取粉丝团成员列表过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_navigation_info(self) -> Dict[str, Any]:
        """
        获取登录后导航栏用户信息

        Returns:
            包含导航信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含用户详细信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查管理器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取导航信息失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.bilibili.com/x/web-interface/nav"

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取导航信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "导航信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取导航信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取导航信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取导航信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取导航信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def get_user_live_info(self) -> Dict[str, Any]:
        """
        获取用户直播相关信息

        Returns:
            包含用户直播信息的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含用户直播信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "获取用户直播信息失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/xlive/web-ucenter/user/get_user_info"

            # 发送请求
            response = Tools.get_http_session().get(
                url=api_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "获取用户直播信息失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 检查数据是否存在
            if "data" not in result:
                return {
                    "success": False,
                    "message": "API响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

            # 成功返回
            return {
                "success": True,
                "message": "用户直播信息获取成功",
                "data": result["data"],
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "获取用户直播信息失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "获取用户直播信息失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "获取用户直播信息失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "获取用户直播信息过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def rename_fans_medal(self, medal_name: str) -> Dict[str, Any]:
        """
        修改粉丝勋章名称

        Args:
            medal_name: 新的粉丝勋章名称

        Returns:
            包含操作结果的字典，固定键名：
            - success: 操作是否成功（布尔值）
            - message: 操作结果消息
            - data: 附加数据（字典）
            - error: 错误信息（失败时存在）
            - status_code: HTTP状态码
            - api_code: B站API返回的代码
        """
        # 检查认证器是否正常初始化
        if not self.initialization_result["success"]:
            return {
                "success": False,
                "message": "操作失败",
                "error": "认证器未正确初始化",
                "status_code": None,
                "api_code": None
            }

        api_url = "https://api.live.bilibili.com/fans_medal/v1/medal/rename"

        try:
            # 准备请求参数
            params = {
                "uid": self.cookies.get("DedeUserID", ""),
                "source": "1",
                "medal_name": medal_name,
                "platform": "pc",
                "csrf_token": self.csrf,
                "csrf": self.csrf
            }

            # 准备请求头
            headers = {
                **self.headers,
                "origin": "https://link.bilibili.com",
                "referer": "https://link.bilibili.com/p/center/index",
                "content-type": "application/x-www-form-urlencoded",
                "priority": "u=1, i"
            }

            # 发送POST请求
            response = Tools.get_http_session().post(
                api_url,
                headers=headers,
                data=params,
                timeout=10,
                verify=self.verify_ssl
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "请求失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 尝试解析JSON响应
            try:
                result = response.json()
            except ValueError:
                return {
                    "success": False,
                    "message": "响应解析失败",
                    "error": "无法解析JSON响应",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 根据B站API返回的code判断操作结果
            api_code = result.get("code", -1)
            api_message = result.get("message", result.get("msg", "未知错误"))

            if api_code == 0:
                return {
                    "success": True,
                    "message": "粉丝勋章名称修改成功",
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                return {
                    "success": False,
                    "message": f"B站API返回错误: {api_message}",
                    "error": api_message,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "请求超时",
                "error": "网络请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "网络连接错误",
                "error": "无法连接到服务器",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "网络请求异常",
                "error": f"请求失败: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "操作过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    # 直播姬版本缓存（类级别，避免每次开播都请求）
    _livehime_version_cache: Dict[str, Any] = {"version": "", "build": 0, "ts": 0.0}

    def get_latest_livehime_version(self, cache_seconds: int = 6 * 3600) -> tuple:
        """
        获取最新的直播姬（PC）版本号与 build。

        B站会对使用过旧客户端版本开播的请求返回 60024（需要人脸认证），
        因此开播时应携带最新的直播姬版本信息。

        Returns:
            (version, build) 例如 ("8.15.0.11311", 11311)；获取失败时返回内置兜底版本
        """
        fallback = ("7.64.0.10819", 10819)
        cache = BilibiliCSRFAuthenticator._livehime_version_cache
        if cache["version"] and time.time() - cache["ts"] < cache_seconds:
            return cache["version"], cache["build"]
        try:
            appsec = "af125a0d5279fd576c1b4418a3e8276d"
            params = {
                "appkey": "aae92bc66f3edfab",
                "system_version": 2,
                "ts": int(time.time()),
            }
            query = urllib.parse.urlencode(sorted(params.items()))
            params["sign"] = hashlib.md5((query + appsec).encode("utf-8")).hexdigest()
            response = Tools.get_http_session().get(
                url="https://api.live.bilibili.com/xlive/app-blink/v1/liveVersionInfo/getHomePageLiveVersion",
                params=params,
                headers={"User-Agent": "LiveHime/" + fallback[0] + " os/Windows pc_app/livehime"},
                verify=self.verify_ssl,
                timeout=10
            )
            result = response.json()
            data = result.get("data") or {}
            version = data.get("curr_version")
            build = data.get("build")
            if result.get("code") == 0 and version and build:
                cache.update({"version": str(version), "build": int(build), "ts": time.time()})
                return cache["version"], cache["build"]
        except Exception:
            pass
        return fallback

    def start_live(self, room_id: int, area_id: int, platform: Literal["pc_link", "web_link", "android_link"]) -> Dict[
        str, Any]:
        """
        开始直播（模拟官方客户端请求）

        Args:
            room_id: 直播间ID
            area_id: 二级分区id
            platform: 直播平台

        Returns:
            包含开播结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含直播流信息等）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的code
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 参数验证
            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": "房间ID无效",
                    "status_code": None,
                    "api_code": None
                }

            if not area_id or area_id <= 0:
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": "分区ID无效",
                    "status_code": None,
                    "api_code": None
                }

            if platform not in ["pc_link", "web_link", "android_link"]:
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": "平台参数无效",
                    "status_code": None,
                    "api_code": None
                }

            # ---- 动态获取最新直播姬版本（版本过旧会触发 60024 人脸认证） ----
            livehime_version, livehime_build = self.get_latest_livehime_version()

            # ---- 平台配置映射 ----
            platform_config = {
                "pc_link": {
                    "user_agent": f"LiveHime/{livehime_version} os/Windows pc_app/livehime build/{livehime_build} osVer/10.0_x86_64",
                    "build": str(livehime_build),
                    "version": livehime_version
                },
                "web_link": {
                    "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                    "build": str(livehime_build),
                    "version": livehime_version
                },
                "android_link": {
                    "user_agent": "BiliApp/7.20.0 (Android 13; Pixel 6)",
                    "build": str(livehime_build),
                    "version": livehime_version
                }
            }

            config = platform_config[platform]

            # ---- 复制请求头，避免污染原始 self.headers ----
            headers = self.headers.copy()
            headers["User-Agent"] = config["user_agent"]
            headers["Content-Type"] = "application/x-www-form-urlencoded"

            # 添加 buvid 头部（如果有）
            if hasattr(self, "buvid3") and self.buvid3:
                headers["buvid"] = self.buvid3

            # 添加 X-Event-TraceID（模拟直播姬）
            if platform == "pc_link":
                import uuid
                trace_id = f"PC_LINK:{uuid.uuid4()}:{int(time.time() * 1000)}"
                headers["X-Event-TraceID"] = trace_id

            csrf = self.csrf
            ts = str(int(time.time()))

            # ---- 构建请求参数（包含 type=2 和 version） ----
            start_data = {
                "access_key": "",
                "appkey": "aae92bc66f3edfab",
                "platform": platform,
                "room_id": room_id,
                "area_v2": area_id,
                "build": config["build"],
                "backup_stream": 0,
                "csrf": csrf,
                "csrf_token": csrf,
                "ts": ts,
                "type": 2,  # 抓包中存在的额外参数
                "version": config["version"]  # 版本参数
            }

            # ---- 排序并生成签名 ----
            sorted_params = sorted(start_data.items(), key=lambda x: x[0])
            query_string = "&".join(f"{k}={v}" for k, v in sorted_params)
            sign_string = query_string + "af125a0d5279fd576c1b4418a3e8276d"
            md5_sign = hashlib.md5(sign_string.encode('utf-8')).hexdigest()
            start_data["sign"] = md5_sign

            # ---- 发送请求（参数放在 URL 查询字符串中） ----
            response = Tools.get_http_session().post(
                url="https://api.live.bilibili.com/room/v1/Room/startLive",
                headers=headers,
                params=start_data,  # 使用 params，数据放在 URL 查询串中
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()
            api_code = result.get("code")

            # 判断开播结果
            if api_code == 0:
                change_status = result.get("data", {}).get("change", 0)
                if change_status == 1:
                    message = "开播成功"
                else:
                    message = result.get("message", "重复开播")

                return {
                    "success": True,
                    "message": message,
                    "data": result.get("data", {}),
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                error_msg = result.get("message", "未知错误")
                return {
                    "success": False,
                    "message": "开播失败",
                    "error": error_msg,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "开播失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "开播失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "开播失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "开播过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def stop_live(self, room_id: int, platform: Literal["pc_link", "web_link", "android_link"]) -> Dict[str, Any]:
        """
        结束直播

        Args:
            room_id: 直播间ID
            platform: 平台类型

        Returns:
            包含操作结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的代码
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "结束直播失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 构建API请求
            api_url = "https://api.live.bilibili.com/room/v1/Room/stopLive"
            headers = self.headers.copy()
            csrf = self.csrf

            data = {
                "platform": platform,
                "room_id": room_id,
                "csrf": csrf,
                "csrf_token": csrf,
            }

            # 发送请求
            response = Tools.get_http_session().post(
                url=api_url,
                headers=headers,
                data=data,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "结束直播失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()
            api_code = result.get("code")

            # 判断操作是否成功
            if api_code == 0:
                # 成功结束直播（包括重复关播的情况）
                return {
                    "success": True,
                    "message": result.get("message", "结束直播成功"),
                    "data": {
                        "change": result.get("data", {}).get("change", 0),
                        "status": result.get("data", {}).get("status", ""),
                        "raw_response": result
                    },
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                # API返回错误
                return {
                    "success": False,
                    "message": "结束直播失败",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "结束直播失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "结束直播失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "结束直播失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "结束直播过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }

    def update_cover(self, cover_url: str) -> Dict[str, Any]:
        """
        更新直播间封面

        Args:
            cover_url: 通过上传接口获取的封面图片URL

        Returns:
            包含更新结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "更新封面失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 检查封面URL是否有效
            if not cover_url or not cover_url.startswith(('http://', 'https://')):
                return {
                    "success": False,
                    "message": "更新封面失败",
                    "error": "封面URL无效",
                    "status_code": None
                }

            # 构建请求参数
            api_url = "https://api.live.bilibili.com/xlive/app-blink/v1/preLive/UpdatePreLiveInfo"
            update_cover_data = {
                "platform": "web",
                "mobi_app": "web",
                "build": 1,
                "cover": cover_url,
                "coverVertical": "",
                "liveDirectionType": 1,
                "csrf_token": self.cookies["bili_jct"],
                "csrf": self.cookies["bili_jct"],
            }

            # 发送请求
            response = Tools.get_http_session().post(
                api_url,
                headers=self.headers,
                data=update_cover_data,
                verify=self.verify_ssl,
                timeout=30
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "更新封面失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 成功返回
            return {
                "success": True,
                "message": "直播间封面更新成功",
                "data": result.get("data", {}),
                "status_code": response.status_code
            }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "更新封面失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "更新封面失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "更新封面失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "更新封面过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def upload_cover(self, image_binary: bytes) -> Dict[str, Any]:
        """
        上传直播间封面到B站(符合官方请求格式)

        Args:
            image_binary: png/jpeg图像的二进制格式数据

        Returns:
            包含上传结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（如图片URL）
            - error: 失败时的错误信息
            - status_code: HTTP状态码（如果有）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "上传失败",
                    "error": "认证器未正确初始化",
                    "status_code": None
                }

            # 检查图片数据是否有效
            if not image_binary or len(image_binary) == 0:
                return {
                    "success": False,
                    "message": "上传失败",
                    "error": "图片数据为空或无效",
                    "status_code": None
                }

            # 构建请求参数
            api_url = "https://api.bilibili.com/x/upload/web/image"

            # 准备multipart/form-data数据
            boundary = '----WebKitFormBoundary' + ''.join(random.choices(string.ascii_letters + string.digits, k=16))
            headers = self.headers.copy()  # 复制headers避免修改原始数据
            headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"

            # 构建multipart body
            data_parts = []

            # 添加普通字段
            fields = {
                "bucket": "live",
                "dir": "new_room_cover",
                "csrf": self.cookies["bili_jct"]
            }

            for name, value in fields.items():
                data_parts.append(
                    f'--{boundary}\r\n'
                    f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
                    f'{value}\r\n'
                )

            data_parts.append(
                f'--{boundary}\r\n'
                f'Content-Disposition: form-data; name="file"; filename="blob"\r\n'
                f'Content-Type: image/jpeg\r\n\r\n'
            )
            data_parts.append(image_binary)
            data_parts.append(f'\r\n--{boundary}--\r\n')

            # 构建最终body
            body = b''
            for part in data_parts:
                if isinstance(part, str):
                    body += part.encode('utf-8')
                else:
                    body += part

            # 发送请求
            response = Tools.get_http_session().post(
                url=api_url,
                headers=headers,
                data=body,
                verify=self.verify_ssl,
                timeout=30  # 添加超时设置
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "上传失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 检查B站API返回状态
            if result.get("code") != 0:
                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": result.get("message", "未知错误"),
                    "status_code": response.status_code,
                    "api_code": result.get("code")
                }

            # 成功返回 - 修正为使用location字段
            if 'data' in result and 'location' in result['data']:
                return {
                    "success": True,
                    "message": "封面上传成功",
                    "data": {
                        "location": result['data']['location'],
                        "etag": result['data'].get('etag', ''),
                        "image_url": result['data']['location']  # 使用location作为图片URL
                    },
                    "status_code": response.status_code
                }
            else:
                return {
                    "success": False,
                    "message": "上传响应格式异常",
                    "error": "响应中缺少必要的数据字段",
                    "status_code": response.status_code,
                    "response_data": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "上传失败",
                "error": "请求超时",
                "status_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "上传失败",
                "error": "网络连接错误",
                "status_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "上传失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "上传过程中发生未知错误",
                "error": str(e),
                "status_code": None
            }

    def send_danmaku(self, room_id: int, message: str, font_size: int = 25,
                     color: int = 16777215, mode: int = 1, bubble: int = 0,
                     reply_mid: int = 0, reply_uname: str = "") -> Dict[str, Any]:
        """
        发送直播间弹幕

        Args:
            room_id: 直播间ID
            message: 弹幕内容
            font_size: 字体大小，默认25
            color: 十进制颜色值，默认16777215（白色）
            mode: 展示模式，默认1
            bubble: 气泡，默认0
            reply_mid: 要@的用户mid，默认0（不@）
            reply_uname: 要@的用户名称，默认空字符串

        Returns:
            包含发送结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据（包含弹幕信息）
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的code
            - blocked_reason: 屏蔽原因（如果被屏蔽）
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None,
                    "blocked_reason": None
                }

            # 验证必要参数
            if not self.csrf:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "缺少bili_jct参数，无法获取csrf token",
                    "status_code": None,
                    "api_code": None,
                    "blocked_reason": None
                }

            if not room_id or room_id <= 0:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "房间ID无效",
                    "status_code": None,
                    "api_code": None,
                    "blocked_reason": None
                }

            if not message or len(message.strip()) == 0:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "弹幕内容不能为空",
                    "status_code": None,
                    "api_code": None,
                    "blocked_reason": None
                }

            # 检查弹幕长度限制（B站限制通常为20个字符）
            if len(message) > 20:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": "弹幕内容过长，最多20个字符",
                    "status_code": None,
                    "api_code": None,
                    "blocked_reason": None
                }

            # 构建请求负载
            payload = {
                "roomid": room_id,
                "msg": message,
                "rnd": int(time.time()),  # 当前Unix时间戳
                "fontsize": font_size,
                "color": color,
                "mode": mode,
                "bubble": bubble,
                "room_type": 0,
                "jumpfrom": 0,
                "reply_mid": reply_mid,
                "reply_attr": 0,
                "reply_uname": reply_uname,
                "replay_dmid": "",
                "statistics": '{"appId":100,"platform":5}',
                "csrf": self.csrf,
                "csrf_token": self.csrf
            }

            api_url = "https://api.live.bilibili.com/msg/send"

            response = Tools.get_http_session().post(
                url=api_url,
                headers=self.headers,
                data=payload,
                verify=self.verify_ssl,
                timeout=10
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "发送弹幕失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text,
                    "blocked_reason": None
                }

            # 解析响应
            result = response.json()

            # 根据B站API返回的code判断是否成功
            api_code = result.get("code", -1)
            api_message = result.get("message", "")
            api_msg = result.get("msg", "")

            # 处理特殊情况：code为0但实际发送失败（屏蔽词等情况）
            if api_code == 0:
                # 检查是否为屏蔽词导致的失败
                if api_message == "f" or api_msg == "f":
                    return {
                        "success": False,
                        "message": "发送弹幕失败",
                        "error": "弹幕内容包含B站屏蔽词",
                        "status_code": response.status_code,
                        "api_code": api_code,
                        "api_response": result,
                        "blocked_reason": "bilibili_sensitive_words"
                    }
                elif api_message == "k" or api_msg == "k":
                    return {
                        "success": False,
                        "message": "发送弹幕失败",
                        "error": "弹幕内容被主播设置的屏蔽词拦截",
                        "status_code": response.status_code,
                        "api_code": api_code,
                        "api_response": result,
                        "blocked_reason": "streamer_blocked_words"
                    }
                else:
                    # 真正成功的情况
                    return {
                        "success": True,
                        "message": "弹幕发送成功",
                        "data": {
                            "mode_info": result.get("data", {}).get("mode_info", {}),
                            "dm_v2": result.get("data", {}).get("dm_v2"),
                            "api_response": result
                        },
                        "status_code": response.status_code,
                        "api_code": api_code,
                        "blocked_reason": None
                    }
            else:
                # 弹幕发送失败
                error_message = result.get("message", "未知错误")
                common_errors = {
                    -101: "账号未登录",
                    -111: "CSRF校验失败",
                    -400: "请求参数错误",
                    1003212: "弹幕内容超出限制长度",
                    10031: "发送频率过快",
                    10030: "重复弹幕",
                    10032: "弹幕包含敏感词"
                }

                # 使用预定义的错误消息或API返回的消息
                if api_code in common_errors:
                    error_message = common_errors[api_code]

                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": error_message,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "api_response": result,
                    "blocked_reason": None
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None,
                "blocked_reason": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None,
                "blocked_reason": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "发送弹幕失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None,
                "blocked_reason": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "发送弹幕过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None,
                "blocked_reason": None
            }

    def wear_fans_medal(self, medal_id: int, target_id: int) -> Dict[str, Any]:
        """
        佩戴粉丝勋章

        Args:
            medal_id: 粉丝勋章ID
            target_id: 目标用户ID（主播UID）

        Returns:
            包含佩戴结果的字典：
            - success: 操作是否成功
            - message: 结果描述信息
            - data: 成功时的数据
            - error: 失败时的错误信息
            - status_code: HTTP状态码
            - api_code: B站API返回的code
        """
        try:
            # 检查认证器是否正常初始化
            if not self.initialization_result["success"]:
                return {
                    "success": False,
                    "message": "佩戴粉丝勋章失败",
                    "error": "认证器未正确初始化",
                    "status_code": None,
                    "api_code": None
                }

            # 验证必要参数
            if not self.csrf:
                return {
                    "success": False,
                    "message": "佩戴粉丝勋章失败",
                    "error": "缺少bili_jct参数，无法获取csrf token",
                    "status_code": None,
                    "api_code": None
                }

            if not medal_id or medal_id <= 0:
                return {
                    "success": False,
                    "message": "佩戴粉丝勋章失败",
                    "error": "勋章ID无效",
                    "status_code": None,
                    "api_code": None
                }

            if not target_id or target_id <= 0:
                return {
                    "success": False,
                    "message": "佩戴粉丝勋章失败",
                    "error": "目标用户ID无效",
                    "status_code": None,
                    "api_code": None
                }

            # 构建请求负载
            payload = {
                "medal_id": medal_id,
                "target_id": target_id,
                "csrf_token": self.csrf,
                "csrf": self.csrf
            }

            api_url = "https://api.live.bilibili.com/xlive/app-ucenter/v1/fansMedal/wear"

            response = Tools.get_http_session().post(
                url=api_url,
                headers=self.headers,
                data=payload,
                verify=self.verify_ssl,
                timeout=10
            )

            # 检查HTTP状态码
            if response.status_code != 200:
                return {
                    "success": False,
                    "message": "佩戴粉丝勋章失败",
                    "error": f"HTTP错误: {response.status_code}",
                    "status_code": response.status_code,
                    "api_code": None,
                    "response_text": response.text
                }

            # 解析响应
            result = response.json()

            # 根据B站API返回的code判断是否成功
            api_code = result.get("code", -1)

            # 成功佩戴粉丝勋章
            if api_code == 0:
                return {
                    "success": True,
                    "message": "粉丝勋章佩戴成功",
                    "data": {
                        "api_response": result
                    },
                    "status_code": response.status_code,
                    "api_code": api_code
                }
            else:
                # 佩戴粉丝勋章失败
                error_message = result.get("message", "未知错误")
                common_errors = {
                    -101: "账号未登录",
                    -111: "CSRF校验失败",
                    -400: "请求参数错误",
                    10032: "勋章不存在",
                    10033: "没有该勋章的佩戴权限",
                    10034: "勋章佩戴失败"
                }

                # 使用预定义的错误消息或API返回的消息
                if api_code in common_errors:
                    error_message = common_errors[api_code]

                return {
                    "success": False,
                    "message": "B站API返回错误",
                    "error": error_message,
                    "status_code": response.status_code,
                    "api_code": api_code,
                    "api_response": result
                }

        except requests.exceptions.Timeout:
            return {
                "success": False,
                "message": "佩戴粉丝勋章失败",
                "error": "请求超时",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.ConnectionError:
            return {
                "success": False,
                "message": "佩戴粉丝勋章失败",
                "error": "网络连接错误",
                "status_code": None,
                "api_code": None
            }
        except requests.exceptions.RequestException as e:
            return {
                "success": False,
                "message": "佩戴粉丝勋章失败",
                "error": f"网络请求异常: {str(e)}",
                "status_code": None,
                "api_code": None
            }
        except Exception as e:
            return {
                "success": False,
                "message": "佩戴粉丝勋章过程中发生未知错误",
                "error": str(e),
                "status_code": None,
                "api_code": None
            }


def _build_user_headers(user_id: Optional[Union[int, str]] = None) -> Optional[Dict[str, str]]:
    """构建带当前/指定用户 Cookie 的标准请求头"""
    cookies_res = get_b_u_c_m().get_user_cookies(user_id)
    if not cookies_res.get("success") or not cookies_res.get("data"):
        return None
    return {
        'User-Agent': _DEFAULT_BROWSER_UA,
        'cookie': Tools.dict_to_cookie_string(cookies_res['data'])
    }


@lru_cache(maxsize=None)
def get_w_s_a():
    if get_b_u_c_m().get_default_user_id():
        headers = _build_user_headers()
        if headers:
            return WbiSigna(headers, GlobalVariableOfData.sslVerification)
    return None


@lru_cache(maxsize=None)
def get_b_u_c_m():
    return BilibiliUserConfigManager(config_path=GlobalVariableOfData.scriptsUsersConfigFilepath)


@lru_cache(maxsize=None)
def get_b_l_i_r():
    headers = {'User-Agent': _DEFAULT_BROWSER_UA}
    return BilibiliLogInRegister(headers, GlobalVariableOfData.sslVerification)


@lru_cache(maxsize=None)
def get_i_c():
    headers = {'User-Agent': _DEFAULT_BROWSER_UA}
    return ImproveCookies(headers, GlobalVariableOfData.sslVerification)


@lru_cache(maxsize=None)
def get_b_a_g():
    headers = {'User-Agent': _DEFAULT_BROWSER_UA}
    return BilibiliApiGeneric(headers, GlobalVariableOfData.sslVerification)


@lru_cache(maxsize=None)
def get_b_s_a_m():
    if get_b_u_c_m().get_default_user_id():
        headers = _build_user_headers()
        if headers:
            return BilibiliSpecialApiManager(headers, GlobalVariableOfData.sslVerification)
    return None


@lru_cache(maxsize=None)
def get_b_l_d_m():
    if get_b_u_c_m().get_default_user_id():
        headers = _build_user_headers()
        if headers:
            return BiliDanmu(headers)
    return None


@lru_cache(maxsize=None)
def get_b_csrf_a():
    if get_b_u_c_m().get_default_user_id():
        headers = _build_user_headers()
        if headers:
            return BilibiliCSRFAuthenticator(headers, GlobalVariableOfData.sslVerification)
    return None


@lru_cache(maxsize=None)
def get_c_d_m():
    # 创建用户常用数据实例
    return CommonDataManager(Path(GlobalVariableOfData.scriptsDataDirpath) / "commonData.json")


def _safe_get_user_name(uid: str) -> str:
    """安全获取用户昵称（失败时回退为 UID:{uid}）"""
    try:
        card_res = get_b_a_g().get_bilibili_user_card(uid)
        if card_res and card_res.get("success"):
            name = ((card_res.get("data") or {}).get("data") or {}).get("card", {}).get("name")
            if name:
                return name
    except Exception:
        pass
    return f"UID:{uid}"


@lru_cache(maxsize=None)
def get_uid_nickname_dict():
    # 获取用户数据文件中保存的用户，仅在 B 站明确返回未登录/过期时移除，避免网络波动误删账号
    uid_nickname_dict = {}
    all_users_res = get_b_u_c_m().get_all_users()
    users_list = (all_users_res.get("data") or {}).get("users", []) if all_users_res.get("success") else []
    for uid_dict in users_list:
        uid = str(uid_dict["user_id"])
        headers = _build_user_headers(uid)
        if not headers:
            continue
        nav_info = BilibiliSpecialApiManager(headers, GlobalVariableOfData.sslVerification).get_nav_info()
        if nav_info.get("success"):
            uname = (nav_info.get("data") or {}).get("uname") or _safe_get_user_name(uid)
            uid_nickname_dict[uname] = uid
        else:
            is_expired = (
                nav_info.get("api_code") == -101
                or ((nav_info.get("response_data") or {}).get("data") or {}).get("isLogin") is False
                or nav_info.get("error") == "用户未登录"
            )
            if is_expired:
                uname = _safe_get_user_name(uid)
                log_save(obs.LOG_INFO, f"❌{uname}({uid}) 登录已过期，已自动移除")
                if get_b_u_c_m().get_default_user_id() == uid:
                    get_b_u_c_m().clear_default_user()
                get_b_u_c_m().delete_user(uid)
            else:
                log_save(obs.LOG_WARNING, f"⚠️账号 {uid} 校验暂时失败({nav_info.get('error', '')})，保留本地配置")
                uid_nickname_dict[_safe_get_user_name(uid)] = uid
    if not get_b_u_c_m().get_user_cookies().get("success"):
        uid_nickname_dict['添加或选择一个账号登录'] = '-1'
    log_save(obs.LOG_INFO, f"║║载入账号字典：{uid_nickname_dict}")
    return uid_nickname_dict


@lru_cache(maxsize=None)
def get_default_user_nickname():
    # 获取 '登录用户' 的昵称
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        uid_map = get_uid_nickname_dict()
        default_user_nickname: Optional[str] = next(
            (name for name, uid in uid_map.items() if str(uid) == str(default_uid)),
            f"UID:{default_uid}"
        )
        log_save(obs.LOG_INFO, f"║║用户：{default_user_nickname} 已登录")
    else:
        default_user_nickname = None
        log_save(obs.LOG_INFO, f"║║用户：⚠️未登录账号")
    return default_user_nickname


@lru_cache(maxsize=None)
def get_room_info_old():
    # 获取 '登录用户' 对应的直播间基础信息
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        room_info_old = get_b_a_g().get_room_info_old(int(default_uid))
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间基础信息：{room_info_old}")
    else:
        room_info_old = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间基础信息：⚠️未登录账号")
    return room_info_old


@lru_cache(maxsize=None)
def get_room_status():
    # 获取 '登录用户' 的 直播间状态
    if get_b_u_c_m().get_default_user_id():
        info = get_room_info_old()
        room_status = (info.get("data") or {}).get("roomStatus") if info and info.get("success") else None
        if room_status:
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间状态：🈶直播间")
        else:
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间状态：🈚直播间")
    else:
        room_status = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间状态：⚠️未登录账号")
    return room_status


@lru_cache(maxsize=None)
def get_room_id():
    # 获取 '登录用户' 的 直播间id
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            info = get_room_info_old()
            room_id = (info.get("data") or {}).get("roomid") if info else None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间id：{room_id}")
        else:
            room_id = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间id：⚠️无直播间")
    else:
        room_id = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间id：⚠️未登录账号")
    return room_id


@lru_cache(maxsize=None)
def get_room_base_info():
    # 获取 '登录用户' 直播间基本信息
    if get_b_u_c_m().get_default_user_id():
        room_id = get_room_id()
        if get_room_status() and room_id:
            res = get_b_a_g().get_room_base_info(room_id)
            room_base_info = res.get("data") if res and res.get("success") else None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间基本信息：{room_base_info}")
        else:
            room_base_info = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间基本信息：⚠️无直播间")
    else:
        room_base_info = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间基本信息：⚠️未登录账号")
    return room_base_info


@lru_cache(maxsize=None)
def get_room_title():
    # 获取 '登录用户' 直播间标题
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            base_info = get_room_base_info()
            room_title = base_info.get("title", "") if base_info else ""
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间标题：{room_title}")
        else:
            room_title = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间标题：⚠️无直播间")
    else:
        room_title = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间标题：⚠️未登录账号")
    return room_title


@lru_cache(maxsize=None)
def get_common_title4number():
    # 添加当前直播间标题 到 常用直播间标题配置文件
    common_title4number = {}
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        if get_room_status():
            current_title = get_room_title()
            if current_title:
                get_c_d_m().add_data(default_uid, "title", current_title)
            for number, commonTitle in enumerate(get_c_d_m().get_data(default_uid, "title")):
                common_title4number[commonTitle] = str(number)
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间标题：{common_title4number}")
        else:
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间标题：⚠️无直播间")
    else:
        log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间标题：⚠️未登录账号")
    return common_title4number


@lru_cache(maxsize=None)
def get_room_news():
    # 获取 直播间公告（直接复用缓存的 get_room_id，减少一次 HTTP 请求）
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        room_id = get_room_id()
        b_s_a_m = get_b_s_a_m()
        if get_room_status() and room_id and b_s_a_m:
            news_res = b_s_a_m.get_room_news(int(default_uid), room_id)
            room_news = (news_res.get("data") or {}).get("content", "") if news_res and news_res.get("success") else ""
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间公告：{room_news}")
        else:
            room_news = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间公告：⚠️无直播间")
    else:
        room_news = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间公告：⚠️未登录账号")
    return room_news


@lru_cache(maxsize=None)
def get_area():
    # 获取 '登录用户' 直播间的分区
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            base_info = get_room_base_info()
            if base_info and base_info.get("parent_area_id"):
                area = {
                    "parent_area_id": str(base_info["parent_area_id"]),
                    "parent_area_name": base_info.get("parent_area_name", ""),
                    "area_id": str(base_info.get("area_id", "-1")),
                    "area_name": base_info.get("area_name", ""),
                }
                log_save(obs.LOG_INFO, f"║║登录账户 的 直播间分区数据：{area}")
            else:
                area = None
                log_save(obs.LOG_INFO, f"║║登录账户 的 直播间分区数据：⚠️未设置分区")
        else:
            area = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播间分区数据：⚠️无直播间")
    else:
        area = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间分区数据：⚠️未登录账号")
    return area


@lru_cache(maxsize=None)
def get_common_areas():
    # 获取 '登录用户' 直播间 常用分区信息
    if get_b_u_c_m().get_default_user_id():
        room_id = get_room_id()
        if get_room_status() and room_id:
            res = get_b_a_g().get_anchor_common_areas(room_id)
            common_areas = res.get("data") if res and res.get("success") else None
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用分区信息：{common_areas}")
        else:
            common_areas = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用分区信息：⚠️无直播间")
    else:
        common_areas = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 常用分区信息：⚠️未登录账号")
    return common_areas


@lru_cache(maxsize=None)
def get_common_area_id_dict_str4common_area_name_dict_str():
    # 获取 '登录用户' 常用直播间分区字典
    common_area_id_dict_str4common_area_name_dict_str = {}
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            common_areas = get_common_areas()
            if common_areas:
                for common_area in common_areas:
                    common_area_id = json.dumps({common_area['parent_id']: common_area['id']}, ensure_ascii=False)
                    common_area_name = json.dumps({common_area['parent_name']: common_area['name']}, ensure_ascii=False)
                    common_area_id_dict_str4common_area_name_dict_str[common_area_name] = common_area_id
            else:
                common_area_id_dict_str4common_area_name_dict_str = {"无常用分区": "-1"}
            id_dict_str4name_dict_value_list = list(common_area_id_dict_str4common_area_name_dict_str.values())
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间分区：{id_dict_str4name_dict_value_list}")
        else:
            common_area_id_dict_str4common_area_name_dict_str = {"⚠️无直播间": '-1'}
            log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间分区：⚠️无直播间")
    else:
        common_area_id_dict_str4common_area_name_dict_str = {"⚠️无直播间": '-1'}
        log_save(obs.LOG_INFO, f"║║登录账户 的 常用直播间分区：⚠️未登录账号")
    return common_area_id_dict_str4common_area_name_dict_str


@lru_cache(maxsize=None)
def get_area_obj_data_list():
    # 获取 B站直播分区信息（仅输出摘要，避免将 150KB 原始 JSON 写入日志）
    if get_b_u_c_m().get_default_user_id():
        area_obj_data_list = get_b_a_g().get_area_obj_list()
        parent_count = len(area_obj_data_list.get("data") or []) if isinstance(area_obj_data_list, dict) else 0
        log_save(obs.LOG_INFO, f"║║获取B站直播分区信息：success={bool(area_obj_data_list and area_obj_data_list.get('success'))}，共 {parent_count} 个一级分区")
    else:
        area_obj_data_list = None
        log_save(obs.LOG_INFO, f"║║获取B站直播分区信息：⚠️未登录账号")
    return area_obj_data_list


@lru_cache(maxsize=None)
def get_parent_live_area_name4parent_live_area_id():
    # 获取 直播间父分区数据
    parent_live_area_name4parent_live_area_id = {}
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            area_list_res = get_area_obj_data_list()
            for AreaObjData in (area_list_res.get("data") or []) if area_list_res else []:
                parent_live_area_name4parent_live_area_id[AreaObjData["name"]] = str(AreaObjData["id"])
            if not get_area() or not parent_live_area_name4parent_live_area_id:
                parent_live_area_name4parent_live_area_id |= {"请选择一级分区": "-1"}
            log_save(obs.LOG_INFO, f"║║获取 直播间父分区数据：{parent_live_area_name4parent_live_area_id}")
        else:
            parent_live_area_name4parent_live_area_id = {'⚠️无直播间': "-1"}
            log_save(obs.LOG_INFO, f"║║获取 直播间父分区数据：⚠️无直播间")
    else:
        parent_live_area_name4parent_live_area_id = {"⚠️未登录账号": "-1"}
        log_save(obs.LOG_INFO, f"║║获取 直播间父分区数据：⚠️未登录账号")
    return parent_live_area_name4parent_live_area_id


@lru_cache(maxsize=None)
def get_sub_live_area_name4sub_live_area_id():
    # 获取 登录账户 的 直播间父分区 对应的 直播间子分区数据
    sub_live_area_name4sub_live_area_id = {}
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            current_area = get_area()
            area_list_res = get_area_obj_data_list()
            if current_area and area_list_res and area_list_res.get("data"):
                target_parent_id = str(current_area["parent_area_id"])
                for AreaObjData in area_list_res["data"]:
                    if target_parent_id == str(AreaObjData["id"]):
                        for subAreaObj in AreaObjData.get("list", []):
                            sub_live_area_name4sub_live_area_id[subAreaObj["name"]] = str(subAreaObj["id"])
                        break
            if not sub_live_area_name4sub_live_area_id:
                sub_live_area_name4sub_live_area_id = {"请选择一级分区": "-1"}
        else:
            sub_live_area_name4sub_live_area_id = {'⚠️无直播间': "-1"}
    else:
        sub_live_area_name4sub_live_area_id = {"⚠️未登录账号": "-1"}
    log_save(obs.LOG_INFO, f"║║获取 直播间父分区 对应的 直播间子分区数据：共 {len(sub_live_area_name4sub_live_area_id)} 个子分区")
    return sub_live_area_name4sub_live_area_id


@lru_cache(maxsize=None)
def get_live_status():
    # 获取 '登录用户' 的 直播状态
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            info = get_room_info_old()
            live_status = (info.get("data") or {}).get("liveStatus") if info else None
            if live_status:
                log_save(obs.LOG_INFO, f"║║登录账户 的 直播状态：直播中👌")
            else:
                log_save(obs.LOG_INFO, f"║║登录账户 的 直播状态：未开播🙌")
        else:
            live_status = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播状态：⚠️无直播间")
    else:
        live_status = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播状态：⚠️未登录账号")
    return live_status


@lru_cache(maxsize=None)
def get_reserve_list():
    # 登录用户的直播预约列表信息
    if get_b_u_c_m().get_default_user_id():
        b_s_a_m = get_b_s_a_m()
        if get_room_status() and b_s_a_m:
            res = b_s_a_m.get_reserve_list()
            reserve_list = (res.get("data") or {}).get("list") if res and res.get("success") else None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约列表信息：{reserve_list}")
        else:
            reserve_list = None
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约列表信息：⚠️无直播间")
    else:
        reserve_list = None
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约列表信息：⚠️未登录账号")
    return reserve_list


@lru_cache(maxsize=None)
def get_reserve_name4reserve_sid():
    # 登录用户的直播预约字典
    reserve_name4reserve_sid = {}
    if get_b_u_c_m().get_default_user_id():
        if get_room_status():
            reserve_list = get_reserve_list()
            if reserve_list:
                for reserve in reserve_list:
                    reserve_sid = str(reserve['reserve_info']['sid'])
                    reserve_name = reserve['reserve_info']['name']
                    reserve_time = datetime.fromtimestamp(reserve['reserve_info']['live_plan_start_time'])
                    reserve_name4reserve_sid[f"{reserve_name}|{reserve_time}"] = reserve_sid
                log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约：{list(reserve_name4reserve_sid.keys())}")
            else:
                reserve_name4reserve_sid = {"无直播预约": "-1"}
        else:
            reserve_name4reserve_sid = {"⚠️无直播间": "-1"}
            log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约：⚠️无直播间")
    else:
        reserve_name4reserve_sid = {"⚠️未登录账号": "-1"}
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播预约：⚠️未登录账号")
    return reserve_name4reserve_sid


@lru_cache(maxsize=None)
def get_common_danmu_setting():
    """
    弹幕客户端创建数/弹幕客户端创建间隔/是否显示进房消息/是否显示粉丝徽章/是否显示其他的粉丝徽章/是否显示未点亮的粉丝徽章/换行显示/是否标记管理员，is_admin不受影响/是否显示时间/防重复的缓存条数/防重复的缓存时长/头像大小/粉丝勋章文字大小/内容文字大小/时间文字大小
    """
    danmu_setting_list = []
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        danmu_client_creations_number = get_c_d_m().get_data(default_uid, "danmuSetting")
        if not danmu_client_creations_number:
            setting = "20/300/1/1/1/1/1/0/0/20/3/16/14/14/14"
            get_c_d_m().add_data(default_uid, "danmuSetting", setting, 1)
            danmu_client_creations_number = [setting]
        danmu_setting_list = [int(item) for item in danmu_client_creations_number[0].split("/")]
    return danmu_setting_list


@lru_cache(maxsize=None)
def get_common_danmu_roomid_dict():
    danmu_roomid_uname_dict = {}
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        common_danmu_roomid = get_c_d_m().get_data(default_uid, "danmuRoomid")
        own_room_id = get_room_id()
        if common_danmu_roomid:
            for danmu_roomid in common_danmu_roomid:
                rid_str = str(danmu_roomid)
                if own_room_id and rid_str == str(own_room_id):
                    base_info = get_room_base_info()
                else:
                    res = get_b_a_g().get_room_base_info(int(danmu_roomid))
                    base_info = res.get("data") if res and res.get("success") else None
                uname = (base_info or {}).get("uname") or f"直播间:{rid_str}"
                danmu_roomid_uname_dict[uname] = rid_str
        else:
            if get_room_status() and own_room_id:
                get_c_d_m().add_data(default_uid, "danmuRoomid", str(own_room_id), 99)
                base_info = get_room_base_info()
                uname = (base_info or {}).get("uname") or f"直播间:{own_room_id}"
                danmu_roomid_uname_dict[uname] = str(own_room_id)
    return danmu_roomid_uname_dict


@lru_cache(maxsize=None)
def get_common_danmu_web_socket_server_prot():
    default_uid = get_b_u_c_m().get_default_user_id()
    if not default_uid:
        return "8765"
    danmu_web_socket_server_prot = get_c_d_m().get_data(default_uid, "danmuWssProt")
    if not danmu_web_socket_server_prot:
        get_c_d_m().add_data(default_uid, "danmuWssProt", "8765", 1)
        return "8765"
    return danmu_web_socket_server_prot[0]


@lru_cache(maxsize=None)
def get_common_danmu_own_big_expression():
    danmu_own_big_expression_dict = {}
    own_big_expression = Path(GlobalVariableOfData.scriptsDataDirpath / "img/own")
    own_big_expression.mkdir(parents=True, exist_ok=True)
    image_extensions = {'.jpg', '.jpeg', '.png', '.gif', '.bmp', '.tiff', '.webp', '.svg'}
    image_files = Tools.list_files_by_extension(str(own_big_expression), image_extensions)
    for image_file in image_files:
        danmu_own_big_expression_dict[Path(image_file).stem] = str(own_big_expression / image_file)
    default_uid = get_b_u_c_m().get_default_user_id()
    if default_uid:
        get_c_d_m().add_data(default_uid, "danmuOwnImg",
                             json.dumps(danmu_own_big_expression_dict, ensure_ascii=False), 1)
    return danmu_own_big_expression_dict


@lru_cache(maxsize=None)
def get_common_danmu_web_css():
    default_css = "body { background-color: rgba(0, 0, 0, 0); margin: 0px auto; overflow: hidden; }"
    default_uid = get_b_u_c_m().get_default_user_id()
    if not default_uid:
        return default_css
    danmu_web_css = get_c_d_m().get_data(default_uid, "danmuWebCss")
    if not danmu_web_css:
        get_c_d_m().add_data(default_uid, "danmuWebCss", default_css, 1)
        return default_css
    return danmu_web_css[0]


@lru_cache(maxsize=None)
def get_common_danmu_emoticons():
    danmu_emoticons_dict = {}
    b_s_a_m = get_b_s_a_m()
    room_dict = get_common_danmu_roomid_dict()
    if not b_s_a_m or not room_dict:
        return danmu_emoticons_dict
    first_room_id = int(str(next(iter(room_dict.values()))))
    res = b_s_a_m.get_room_emoticons(first_room_id)
    if not res or not res.get("success"):
        return danmu_emoticons_dict
    pkg_list = (res.get("data") or {}).get("data") or []
    if not pkg_list:
        return danmu_emoticons_dict
    for emoji in pkg_list[0].get("emoticons") or []:
        danmu_emoticons_dict[emoji["emoji"]] = json.dumps(emoji, ensure_ascii=False)
    return danmu_emoticons_dict


@lru_cache(maxsize=None)
def get_common_script_setting():
    """
    是否联动推流和开播/是否联动推流和停播/是否自动填写推流服务器/是否每次重置弹幕源
    """
    script_setting_list = []
    if get_b_u_c_m().get_default_user_id():
        script_setting_data = get_c_d_m().get_data("system", "scriptSetting")
        if not script_setting_data:
            setting = "0/0/0/0"
            get_c_d_m().add_data("system", "scriptSetting", setting, 1)
            script_setting_data = [setting]
        script_setting_list = [int(item) for item in script_setting_data[0].split("/")]
    return script_setting_list


@lru_cache(maxsize=None)
def get_common_widget_visibility() -> dict[str, int]:
    widget_visibility_dict = {}
    default_uid = get_b_u_c_m().get_default_user_id()
    if not default_uid:
        return widget_visibility_dict
    widget_visibility_setting = get_c_d_m().get_data(default_uid, "widgetVisibility")
    if not widget_visibility_setting:
        get_c_d_m().add_data(default_uid, "widgetVisibility", "{}", 1)
        return widget_visibility_dict
    try:
        parsed = json.loads(widget_visibility_setting[0])
    except Exception:
        return widget_visibility_dict
    if isinstance(parsed, dict):
        for key, val in parsed.items():
            widget_visibility_dict[key] = int(val)
    return widget_visibility_dict


def clear_cache():
    # 清除函数缓存（包含 get_b_csrf_a，避免切换/登录账号后继续使用旧认证器）
    get_w_s_a.cache_clear()
    get_b_u_c_m.cache_clear()
    get_b_a_g.cache_clear()
    get_b_l_i_r.cache_clear()
    get_i_c.cache_clear()
    get_b_l_d_m.cache_clear()
    get_b_s_a_m.cache_clear()
    get_b_csrf_a.cache_clear()
    get_c_d_m.cache_clear()
    get_uid_nickname_dict.cache_clear()
    get_default_user_nickname.cache_clear()
    get_room_info_old.cache_clear()
    get_room_status.cache_clear()
    get_room_id.cache_clear()
    get_room_base_info.cache_clear()
    get_room_title.cache_clear()
    get_common_title4number.cache_clear()
    get_room_news.cache_clear()
    get_area.cache_clear()
    get_common_areas.cache_clear()
    get_common_area_id_dict_str4common_area_name_dict_str.cache_clear()
    get_area_obj_data_list.cache_clear()
    get_parent_live_area_name4parent_live_area_id.cache_clear()
    get_sub_live_area_name4sub_live_area_id.cache_clear()
    get_live_status.cache_clear()
    get_reserve_list.cache_clear()
    get_reserve_name4reserve_sid.cache_clear()
    get_common_danmu_setting.cache_clear()
    get_common_danmu_roomid_dict.cache_clear()
    get_common_danmu_web_socket_server_prot.cache_clear()
    get_common_danmu_own_big_expression.cache_clear()
    get_common_danmu_web_css.cache_clear()
    get_common_danmu_emoticons.cache_clear()
    get_common_script_setting.cache_clear()
    get_common_widget_visibility.cache_clear()


# ====================================================================================================================


# -----------------------------------------------------------
# OBS Script Functions                                      -
# -----------------------------------------------------------

script_version = bytes.fromhex('302e342e3130').decode('utf-8')
"""脚本版本''.encode().hex()"""


class GlobalVariableOfData:
    """定义了一些全局变量"""
    ws_server = None
    cdm = None
    _danmu_loop: Optional[asyncio.AbstractEventLoop] = None
    browserSource = None
    props_dict: Dict[str, Any] = {}
    """属性集字典"""
    causeOfTheFrontDeskIncident = ""
    """前台事件引起的原因"""
    update_widget_for_props_dict: dict[str, set[str]] = {}
    """根据控件属性集更新控件"""
    script_loading_is: bool = False
    """是否正式加载脚本"""
    widget_loading_number: int = 0
    """控件加载顺序"""
    isScript_propertiesIs: bool = False  # Script_properties()被调用
    """是否允许Script_properties()被调用"""
    script_settings: Any = None  # #脚本的所有设定属性集
    """脚本的所有设定属性集"""

    _log_lines: List[str] = []
    _log_lock = threading.Lock()
    _log_max_lines: int = 10000
    logRecording: str = ""  # #兼容保留字段，实际日志通过 _log_lines O(1) 缓存
    """日志记录的文本"""
    networkConnectionStatus: bool = False  # #网络连接状态
    """网络连接状态"""
    sslVerification: bool = True
    """SSL验证"""
    _network_checked_at: float = 0.0
    _network_check_ttl: float = 300.0
    _dirs_initialized: bool = False

    # 文件配置类-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    scriptsDataDirpath: Optional[Path] = None  # #脚本所在目录，末尾带/
    """脚本所在目录，末尾不带/"""
    scriptsUsersConfigFilepath: Optional[Path] = None  # #用户配置文件路径
    """用户配置文件路径"""
    scriptsTempDir: Optional[Path] = None  # #临时文件文件夹
    """临时文件文件夹"""
    scriptsLogDir: Optional[Path] = None  # #日志文件文件夹
    """日志文件文件夹"""
    scriptsCacheDir: Optional[Path] = None  # #缓存文件文件夹
    """缓存文件文件夹"""

    # 用户类-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    loginQrCode_key: str = None  # ##登陆二维码密钥
    """登陆二维码密钥"""
    loginQrCodeReturn: Optional[dict[str, Union[dict[str, str], int]]] = {}  # ##登陆二维码返回数据
    """登陆二维码返回数据"""
    loginQRCodePillowImg = None  # ##登录二维码的pillow_img实例
    """登录二维码的pillow_img实例"""
    HTML_CONTENT = ""
    """html模板"""
    server_thread = None
    """服务线程"""
    danmu_running = False
    """弹幕运行标志"""
    danmu_run_status = False
    """弹幕运行状态"""
    _danmu_log_lines: List[str] = []
    danmuLog: str = ''
    """弹幕日志"""
    danmuLogDir: Optional[Path] = None
    """日志文件文件夹"""

    @classmethod
    def get_log_recording(cls) -> str:
        with cls._log_lock:
            if cls._log_lines:
                return "\n".join(cls._log_lines) + "\n"
            return cls.logRecording

    @classmethod
    def get_danmu_log_recording(cls) -> str:
        if cls._danmu_log_lines:
            return "\n".join(cls._danmu_log_lines) + "\n"
        return cls.danmuLog


class ExplanatoryDictionary:
    """定义了一些数据的说明字典"""
    textBox_type_name4textBox_type: Dict[int, str] = {
        obs.OBS_TEXT_INFO_NORMAL: '正常信息',
        obs.OBS_TEXT_INFO_WARNING: '警告信息',
        obs.OBS_TEXT_INFO_ERROR: '错误信息'
    }
    """只读文本框的消息类型 说明字典"""

    information4frontend_event: Dict[int, str] = {
        # 推流相关事件
        obs.OBS_FRONTEND_EVENT_STREAMING_STARTING: "推流正在启动",
        obs.OBS_FRONTEND_EVENT_STREAMING_STARTED: "推流已开始",
        obs.OBS_FRONTEND_EVENT_STREAMING_STOPPING: "推流正在停止",
        obs.OBS_FRONTEND_EVENT_STREAMING_STOPPED: "推流已停止",

        # 录制相关事件
        obs.OBS_FRONTEND_EVENT_RECORDING_STARTING: "录制正在启动",
        obs.OBS_FRONTEND_EVENT_RECORDING_STARTED: "录制已开始",
        obs.OBS_FRONTEND_EVENT_RECORDING_STOPPING: "录制正在停止",
        obs.OBS_FRONTEND_EVENT_RECORDING_STOPPED: "录制已停止",
        obs.OBS_FRONTEND_EVENT_RECORDING_PAUSED: "录制已暂停",
        obs.OBS_FRONTEND_EVENT_RECORDING_UNPAUSED: "录制已恢复",

        # 回放缓存相关事件
        obs.OBS_FRONTEND_EVENT_REPLAY_BUFFER_STARTING: "回放缓存正在启动",
        obs.OBS_FRONTEND_EVENT_REPLAY_BUFFER_STARTED: "回放缓存已开始",
        obs.OBS_FRONTEND_EVENT_REPLAY_BUFFER_STOPPING: "回放缓存正在停止",
        obs.OBS_FRONTEND_EVENT_REPLAY_BUFFER_STOPPED: "回放缓存已停止",
        obs.OBS_FRONTEND_EVENT_REPLAY_BUFFER_SAVED: "回放已保存",

        # 场景相关事件
        obs.OBS_FRONTEND_EVENT_SCENE_CHANGED: "当前场景已改变",
        obs.OBS_FRONTEND_EVENT_PREVIEW_SCENE_CHANGED: "预览场景已改变",
        obs.OBS_FRONTEND_EVENT_SCENE_LIST_CHANGED: "场景列表已改变",

        # 转场相关事件
        obs.OBS_FRONTEND_EVENT_TRANSITION_CHANGED: "转场效果已改变",
        obs.OBS_FRONTEND_EVENT_TRANSITION_STOPPED: "转场效果已停止",
        obs.OBS_FRONTEND_EVENT_TRANSITION_LIST_CHANGED: "转场列表已改变",
        obs.OBS_FRONTEND_EVENT_TRANSITION_DURATION_CHANGED: "转场持续时间已更改",

        # 配置文件相关事件
        obs.OBS_FRONTEND_EVENT_PROFILE_CHANGING: "配置文件即将切换",
        obs.OBS_FRONTEND_EVENT_PROFILE_CHANGED: "配置文件已切换",
        obs.OBS_FRONTEND_EVENT_PROFILE_LIST_CHANGED: "配置文件列表已改变",
        obs.OBS_FRONTEND_EVENT_PROFILE_RENAMED: "配置文件已重命名",

        # 场景集合相关事件
        obs.OBS_FRONTEND_EVENT_SCENE_COLLECTION_CHANGING: "场景集合即将切换",
        obs.OBS_FRONTEND_EVENT_SCENE_COLLECTION_CHANGED: "场景集合已切换",
        obs.OBS_FRONTEND_EVENT_SCENE_COLLECTION_LIST_CHANGED: "场景集合列表已改变",
        obs.OBS_FRONTEND_EVENT_SCENE_COLLECTION_RENAMED: "场景集合已重命名",
        obs.OBS_FRONTEND_EVENT_SCENE_COLLECTION_CLEANUP: "场景集合清理完成",

        # 工作室模式事件
        obs.OBS_FRONTEND_EVENT_STUDIO_MODE_ENABLED: "工作室模式已启用",
        obs.OBS_FRONTEND_EVENT_STUDIO_MODE_DISABLED: "工作室模式已禁用",

        # 系统级事件
        obs.OBS_FRONTEND_EVENT_EXIT: "OBS 即将退出",
        obs.OBS_FRONTEND_EVENT_FINISHED_LOADING: "OBS 完成加载",
        obs.OBS_FRONTEND_EVENT_SCRIPTING_SHUTDOWN: "脚本关闭中",

        # 虚拟摄像头事件
        obs.OBS_FRONTEND_EVENT_VIRTUALCAM_STARTED: "虚拟摄像头已启动",
        obs.OBS_FRONTEND_EVENT_VIRTUALCAM_STOPPED: "虚拟摄像头已停止",

        # 控制条事件
        obs.OBS_FRONTEND_EVENT_TBAR_VALUE_CHANGED: "转场控制条(T-Bar)值已改变",

        # OBS 28+ 新增事件
        obs.OBS_FRONTEND_EVENT_SCREENSHOT_TAKEN: "截图已完成",
        obs.OBS_FRONTEND_EVENT_THEME_CHANGED: "主题已更改"
    }
    """obs前台事件 说明字典"""

    log_type: Dict[int, str] = {
        obs.LOG_INFO: "INFO",
        obs.LOG_DEBUG: "DEBUG",
        obs.LOG_WARNING: "WARNING",
        obs.LOG_ERROR: "ERROR"
    }
    """obs日志警告等级 说明字典"""

    information4login_qr_return_code: Dict[int, str] = {
        0: "登录成功",
        86101: "未扫码",
        86090: "二维码已扫码未确认",
        86038: "二维码已失效",
    }
    """登陆二维码返回码 说明字典"""


def log_save(log_level, log_str: str) -> None:
    """
    输出并保存日志（线程安全 O(1) 缓冲，避免长字符串 += 性能退化与无限内存增长）
    Args:
        log_level: 日志等级

            - obs.LOG_INFO
            - obs.LOG_DEBUG
            - obs.LOG_WARNING
            - obs.LOG_ERROR
        log_str: 日志内容
    Returns: None
    """
    now: datetime = datetime.now()
    formatted: str = now.strftime("%Y/%m/%d %H:%M:%S")
    level_name: str = ExplanatoryDictionary.log_type.get(log_level, str(log_level))
    log_text: str = f"{script_version} 【{formatted}】【{level_name}】 \t{log_str}"
    obs.script_log(log_level, log_str)
    with GlobalVariableOfData._log_lock:
        GlobalVariableOfData._log_lines.append(log_text)
        if len(GlobalVariableOfData._log_lines) > GlobalVariableOfData._log_max_lines:
            del GlobalVariableOfData._log_lines[:len(GlobalVariableOfData._log_lines) - GlobalVariableOfData._log_max_lines]


@dataclass
class ControlBase:
    """控件基类"""
    ControlType: Literal[
        "Base", "CheckBox", "DigitalDisplay", "TextBox", "Button", "ComboBox", "PathBox", "Group"] = "Base"
    """📵控件的基本类型"""
    Obj: Any = None
    """📵控件的obs对象"""
    Props: str = None
    """📵控件属于哪个属性集"""
    Number: int = 0
    """📵控件的加载顺序数"""
    Name: str = ""
    """📵控件的唯一名"""
    Description: str = ""
    """📵控件显示给用户的信息"""
    Visible: bool = False
    """控件的可见状态"""
    Enabled: bool = False
    """控件的可用状态"""
    ModifiedIs: bool = False
    """📵控件变动是否触发钩子函数"""


class _ControlManagerBase:
    """通用控件管理器基类，统一 CheckBox/DigitalDisplay/TextBox/Button/ComboBox/PathBox/Group 的增删查逻辑"""
    _control_cls: Any = ControlBase
    _label: str = "控件"

    def __init__(self, on_change: Optional[Callable[[], None]] = None):
        self._controls: Dict[str, Any] = {}
        self._loading_order: List[Any] = []
        self._on_change = on_change

    def _notify_change(self):
        if self._on_change is not None:
            self._on_change()

    def add(self, name: str, **kwargs):
        if name in self._controls:
            raise ValueError(f"{self._label} '{name}' 已存在")
        if "Name" not in kwargs:
            kwargs["Name"] = name
        control = self._control_cls(**kwargs)
        self._controls[name] = control
        self._loading_order.append(control)
        setattr(self, name, control)
        self._notify_change()
        return control

    def get(self, name: str):
        return self._controls.get(name)

    def remove(self, name: str) -> bool:
        if name in self._controls:
            control = self._controls.pop(name)
            if hasattr(self, name):
                delattr(self, name)
            if control in self._loading_order:
                self._loading_order.remove(control)
            self._notify_change()
            return True
        return False

    def __iter__(self) -> Iterator[Any]:
        return iter(self._controls.values())

    def __len__(self) -> int:
        return len(self._controls)

    def __contains__(self, name: str) -> bool:
        return name in self._controls

    def get_loading_order(self) -> List[Any]:
        return sorted(self._loading_order, key=lambda c: c.Number)


class Widget:
    """表单管理器，管理所有控件"""

    class CheckBoxPs(_ControlManagerBase):
        """复选框控件管理器"""
        _label = "复选框"

        @dataclass
        class CheckBoxP(ControlBase):
            """复选框控件实例"""
            ControlType: str = "CheckBox"
            Bool: bool = False

            def __repr__(self) -> str:
                return f"<CheckBoxP Name='{self.Name}' Number={self.Number} Type='复选框' Bool={self.Bool}>"

        _control_cls = CheckBoxP

    class DigitalDisplayPs(_ControlManagerBase):
        """数字框控件管理器"""
        _label = "数字框"

        @dataclass
        class DigitalDisplayP(ControlBase):
            """数字框控件实例"""
            ControlType: str = "DigitalDisplay"
            Type: Literal["ThereIsASlider", "NoSlider"] = ""
            Value: int = 0
            Suffix: str = ""
            Min: int = 0
            Max: int = 0
            Step: int = 0

            def __repr__(self) -> str:
                type_name = "滑块数字框" if self.Type == "ThereIsASlider" else "普通数字框"
                return f"<DigitalDisplayP Name='{self.Name}' Number={self.Number} Type='{type_name}' Min={self.Min} Max={self.Max}>"

        _control_cls = DigitalDisplayP

    class TextBoxPs(_ControlManagerBase):
        """文本框控件管理器"""
        _label = "文本框"

        @dataclass
        class TextBoxP(ControlBase):
            """文本框控件实例"""
            ControlType: str = "TextBox"
            Type: Optional[int] = None
            LongDescription: str = ""
            Text: str = ""
            InfoType: Any = obs.OBS_TEXT_INFO_NORMAL

            def __repr__(self) -> str:
                type_name = "未知类文本框"
                if self.Type == obs.OBS_TEXT_DEFAULT:
                    type_name = "单行文本"
                elif self.Type == obs.OBS_TEXT_PASSWORD:
                    type_name = "单行文本（带密码）"
                elif self.Type == obs.OBS_TEXT_MULTILINE:
                    type_name = "多行文本"
                elif self.Type == obs.OBS_TEXT_INFO:
                    type_name = "只读信息文本"
                return f"<TextBoxP Name='{self.Name}' Number={self.Number} Type='{type_name}' Text='{self.Text}'>"

        _control_cls = TextBoxP

    class ButtonPs(_ControlManagerBase):
        """按钮控件管理器"""
        _label = "按钮"

        @dataclass
        class ButtonP(ControlBase):
            """按钮控件实例"""
            ControlType: str = "Button"
            Type: Optional[int] = None
            Callback: Optional[Callable[[Any, Any], Literal[True, False]]] = None
            Url: str = ""

            def __repr__(self) -> str:
                type_name = "未知类按钮"
                if self.Type == obs.OBS_BUTTON_DEFAULT:
                    type_name = "标准按钮"
                elif self.Type == obs.OBS_BUTTON_URL:
                    type_name = "打开 URL 的按钮"
                return f"<ButtonP Name='{self.Name}' Number={self.Number} Type='{type_name}' Callback={self.Callback is not None}>"

        _control_cls = ButtonP

    class ComboBoxPs(_ControlManagerBase):
        """组合框控件管理器"""
        _label = "组合框"

        @dataclass
        class ComboBoxP(ControlBase):
            """组合框控件实例"""
            ControlType: str = "ComboBox"
            Type: Optional[int] = None
            LongDescription: str = ""
            Text: str = ""
            Value: str = ""
            Dictionary: Dict[str, Any] = field(default_factory=dict)

            def __repr__(self) -> str:
                type_name = "未知类组合框"
                if self.Type == obs.OBS_COMBO_TYPE_EDITABLE:
                    type_name = "可以编辑。 仅与字符串列表一起使用"
                elif self.Type == obs.OBS_COMBO_TYPE_LIST:
                    type_name = "不可编辑。显示为组合框"
                elif self.Type == obs.OBS_COMBO_TYPE_RADIO:
                    type_name = "不可编辑。显示为单选按钮"
                return f"<ComboBoxP Name='{self.Name}' Number={self.Number} Type='{type_name}' Text='{self.Text}'>"

        _control_cls = ComboBoxP

    class PathBoxPs(_ControlManagerBase):
        """路径对话框控件管理器"""
        _label = "路径对话框"

        @dataclass
        class PathBoxP(ControlBase):
            """路径对话框控件实例"""
            ControlType: str = "PathBox"
            Type: Optional[int] = None
            Text: str = ""
            Filter: Optional[str] = ""
            StartPath: str = ""

            def __repr__(self) -> str:
                type_name = "未知类型路径对话框"
                if self.Type == obs.OBS_PATH_FILE:
                    type_name = "文件对话框"
                elif self.Type == obs.OBS_PATH_FILE_SAVE:
                    type_name = "保存文件对话框"
                elif self.Type == obs.OBS_PATH_DIRECTORY:
                    type_name = "文件夹对话框"
                return f"<PathBoxP Name='{self.Name}' Number={self.Number} Type='{type_name}' Text='{self.Text}'>"

        _control_cls = PathBoxP

    class GroupPs(_ControlManagerBase):
        """分组框控件管理器"""
        _label = "分组框"

        @dataclass
        class GroupP(ControlBase):
            """分组框控件实例（独立控件）"""
            ControlType: str = "Group"
            Type: Any = None
            GroupProps: Any = None
            Bool: Any = False

            def __repr__(self) -> str:
                type_name = "未知类分组框"
                if self.Type == obs.OBS_GROUP_NORMAL:
                    type_name = "只有名称和内容的普通组"
                elif self.Type == obs.OBS_GROUP_CHECKABLE:
                    type_name = "具有复选框、名称和内容的可选组"
                return f"<GroupP Name='{self.Name}' Number={self.Number} Type='{type_name}'>"

        _control_cls = GroupP

        @property
        def _groups(self):
            return self._controls

    def __init__(self):
        """初始化表单管理器"""
        self._dirty: bool = True
        self.CheckBox = Widget.CheckBoxPs(self._mark_dirty)
        self.DigitalDisplay = Widget.DigitalDisplayPs(self._mark_dirty)
        self.TextBox = Widget.TextBoxPs(self._mark_dirty)
        self.Button = Widget.ButtonPs(self._mark_dirty)
        self.ComboBox = Widget.ComboBoxPs(self._mark_dirty)
        self.PathBox = Widget.PathBoxPs(self._mark_dirty)
        self.Group = Widget.GroupPs(self._mark_dirty)
        self.widget_Button_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_Group_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_TextBox_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_ComboBox_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_PathBox_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_DigitalDisplay_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_CheckBox_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        self.widget_list: List[str] = []
        self.props_Collection: dict[str, set[str]] = {}
        self._all_controls: List[Any] = []
        self._loading_dict: Dict[int, Any] = {}
        self._sorted_controls_cache: List[Any] = []

    def _mark_dirty(self):
        self._dirty = True

    @property
    def widget_dict_all(self) -> dict[
        Literal["Button", "Group", "TextBox", "ComboBox", "PathBox", "DigitalDisplay", "CheckBox"], dict[
            str, dict[str, dict[str, Union[Callable[[Any, Any], bool], str]]]]]:
        """记录7大控件类型的所有控件的不变属性"""
        return {
            "Button": self.widget_Button_dict,
            "Group": self.widget_Group_dict,
            "TextBox": self.widget_TextBox_dict,
            "ComboBox": self.widget_ComboBox_dict,
            "PathBox": self.widget_PathBox_dict,
            "DigitalDisplay": self.widget_DigitalDisplay_dict,
            "CheckBox": self.widget_CheckBox_dict,
        }

    @property
    def verification_number_controls(self):
        """和排序列表进行控件数量验证"""
        return len(self.widget_list) == len(self.get_sorted_controls())

    def _update_all_controls(self):
        """更新所有控件列表"""
        self._all_controls = []
        self._all_controls.extend(self.CheckBox)
        self._all_controls.extend(self.DigitalDisplay)
        self._all_controls.extend(self.TextBox)
        self._all_controls.extend(self.Button)
        self._all_controls.extend(self.ComboBox)
        self._all_controls.extend(self.PathBox)
        self._all_controls.extend(self.Group)

    def loading(self):
        """按载入次序排序所有控件（结果缓存，仅在脏标记时重新构建）"""
        self._update_all_controls()
        sorted_controls = sorted(self._all_controls, key=lambda c: c.Number)
        name_dict = {}
        self._loading_dict = {}
        for control in sorted_controls:
            if control.Name in name_dict:
                existing_control = name_dict[control.Name]
                raise ValueError(
                    f"控件名称冲突: 控件 '{control.Name}' "
                    f"(类型: {type(control).__name__}, 载入次序: {control.Number}) 与 "
                    f"'{existing_control.Name}' "
                    f"(类型: {type(existing_control).__name__}, 载入次序: {existing_control.Number}) 重名"
                )
            name_dict[control.Name] = control
            if control.Number in self._loading_dict:
                existing_control = self._loading_dict[control.Number]
                raise ValueError(
                    f"载入次序冲突: 控件 '{control.Name}' (类型: {type(control).__name__}) 和 "
                    f"'{existing_control.Name}' (类型: {type(existing_control).__name__}) "
                    f"使用相同的Number值 {control.Number}"
                )
            self._loading_dict[control.Number] = control
        self._sorted_controls_cache = sorted_controls
        self._dirty = False

    def _ensure_loaded(self):
        if self._dirty:
            self.loading()

    def get_control_by_number(self, number: int) -> Optional[Any]:
        """通过载入次序获取控件"""
        self._ensure_loaded()
        return self._loading_dict.get(number)

    def get_control_by_name(self, name: str) -> Optional[Any]:
        """通过名称获取控件"""
        for manager in (self.CheckBox, self.DigitalDisplay, self.TextBox,
                        self.Button, self.ComboBox, self.PathBox, self.Group):
            if name in manager:
                return manager.get(name)
        return None

    def get_sorted_controls(self) -> List[Any]:
        """获取按载入次序排序的所有控件列表"""
        self._ensure_loaded()
        return list(self._sorted_controls_cache)

    def clean(self):
        """清除所有控件并重置表单"""
        self.CheckBox = Widget.CheckBoxPs(self._mark_dirty)
        self.DigitalDisplay = Widget.DigitalDisplayPs(self._mark_dirty)
        self.TextBox = Widget.TextBoxPs(self._mark_dirty)
        self.Button = Widget.ButtonPs(self._mark_dirty)
        self.ComboBox = Widget.ComboBoxPs(self._mark_dirty)
        self.PathBox = Widget.PathBoxPs(self._mark_dirty)
        self.Group = Widget.GroupPs(self._mark_dirty)
        self._all_controls = []
        self._loading_dict = {}
        self._sorted_controls_cache = []
        self._dirty = True
        return self

    def preliminary_configuration_control(self):
        """
        创建初始控件
        """
        for basic_types_controls, ps_map in self.widget_dict_all.items():
            widget_types_controls = getattr(self, basic_types_controls)
            for Ps, controls in ps_map.items():
                if Ps not in self.props_Collection:
                    self.props_Collection[Ps] = set()
                for name, cfg in controls.items():
                    obj = widget_types_controls.add(name)
                    obj.Name = cfg["Name"]
                    self.props_Collection[Ps].add(obj.Name)
                    if obj.ControlType in ("DigitalDisplay", "TextBox", "Button", "ComboBox", "PathBox", "Group"):
                        obj.Type = cfg["Type"]
                    if obj.ControlType == "Button":
                        obj.Callback = cfg["Callback"]
                        if obj.Type == obs.OBS_BUTTON_URL:
                            obj.Url = cfg["Url"]
                    elif obj.ControlType == "Group":
                        obj.GroupProps = cfg["GroupProps"]
                    elif obj.ControlType in ("TextBox", "ComboBox"):
                        obj.LongDescription = cfg.get("LongDescription", "")
                    elif obj.ControlType == "DigitalDisplay":
                        obj.Suffix = cfg["Suffix"]
                    elif obj.ControlType == "PathBox":
                        obj.Filter = cfg["Filter"]
                        obj.StartPath = cfg["StartPath"]
                    obj.Number = self.widget_list.index(obj.Name)
                    obj.ModifiedIs = cfg["ModifiedIs"]
                    obj.Description = cfg["Description"]
                    obj.Props = Ps
        self._dirty = True

    def __repr__(self) -> str:
        """返回表单的可读表示形式"""
        self._ensure_loaded()
        return f"<Widget controls={len(self._all_controls)}>"


def trigger_frontend_event(event):
    """
    处理前端事件
    Args:
        event: obs前端事件

    Returns:

    """
    event_desc = ExplanatoryDictionary.information4frontend_event.get(event, f"未知事件({event})")
    log_save(obs.LOG_INFO, f"监测到obs前端事件: {event_desc}")

    if GlobalVariableOfData.causeOfTheFrontDeskIncident:
        log_save(obs.LOG_INFO, f"此次 事件 由【{GlobalVariableOfData.causeOfTheFrontDeskIncident}】引起")

    should_clear_cache = False
    if event == obs.OBS_FRONTEND_EVENT_STREAMING_STARTED:
        if not GlobalVariableOfData.causeOfTheFrontDeskIncident:
            log_save(obs.LOG_INFO, "此次 推流已开始 事件 由前台按钮【开始直播】引起")

        if widget.CheckBox.linkStreamLiveStart.Bool:
            if get_b_u_c_m().get_default_user_id() and get_room_status():
                if not get_live_status():
                    log_save(obs.LOG_INFO, "未开播，此次 推流已开始 事件 发送 直播申请")
                    ButtonFunction.button_function_start_live()
                else:
                    log_save(obs.LOG_INFO, "正在直播，此次 推流已开始 事件 不发送 直播申请")
            else:
                log_save(obs.LOG_WARNING, "未登录账号或无直播间，跳过自动开播")
        GlobalVariableOfData.causeOfTheFrontDeskIncident = ""
        should_clear_cache = True
    elif event == obs.OBS_FRONTEND_EVENT_STREAMING_STOPPED:
        if not GlobalVariableOfData.causeOfTheFrontDeskIncident:
            log_save(obs.LOG_INFO, "此次 推流已结束 事件 由前台按钮【停止直播】引起")

        if widget.CheckBox.linkStreamLiveStop.Bool:
            if GlobalVariableOfData.causeOfTheFrontDeskIncident == "开始直播并复制推流码":
                log_save(obs.LOG_INFO, "此次 推流已结束 事件 不发送 撤销直播申请")
            elif get_b_u_c_m().get_default_user_id() and get_room_status():
                if get_live_status():
                    log_save(obs.LOG_INFO, "正在直播，此次 推流已结束 事件 发送 撤销直播申请")
                    ButtonFunction.button_function_stop_live()
        GlobalVariableOfData.causeOfTheFrontDeskIncident = ""
        should_clear_cache = True
    elif event == obs.OBS_FRONTEND_EVENT_FINISHED_LOADING:
        # 尝试关闭弹幕web
        if widget.CheckBox.resetDanmuSource.Bool:
            log_save(obs.LOG_INFO, "此次 OBS 完成加载 事件 清除哔哩哔哩弹幕浏览器源")
            ButtonFunction.button_function_remove_danmu_browser()
    elif event == obs.OBS_FRONTEND_EVENT_SCRIPTING_SHUTDOWN:
        if get_b_u_c_m().get_default_user_id() and get_room_status() and get_live_status():
            log_save(obs.LOG_INFO, "正在直播，此次 脚本关闭中 事件 发送 撤销直播申请")
            ButtonFunction.button_function_stop_live()
        should_clear_cache = True

    if should_clear_cache:
        clear_cache()
    return True


def property_modified(t: str) -> bool:
    """
    控件变动拉钩
    Args:
        t: 控件全局唯一名

    Returns:

    """
    log_save(obs.LOG_INFO, f"检测到控件【{t}】变动事件")
    if t == "bottom_button":  # 这个按钮用来标记脚本开始构造控件
        log_save(obs.LOG_INFO, f"检测到脚本构造控件体开始，断开控件事件钩子")
        GlobalVariableOfData.isScript_propertiesIs = True
    if t == "top_button":
        log_save(obs.LOG_INFO, f"检测到脚本构造控件体结束，启动控件事件钩子")
        GlobalVariableOfData.isScript_propertiesIs = False
    if not GlobalVariableOfData.isScript_propertiesIs:
        if t == "room_parentArea_comboBox":
            return ButtonFunction.button_function_start_parent_area()
        elif t == "room_cover_fileDialogBox":
            return ButtonFunction.button_function_update_room_cover()
        elif t == "room_commonAreas_comboBox":
            return ButtonFunction.button_function_true_live_room_common_area()
        elif t == "live_bookings_day_digitalSlider":
            return ButtonFunction.button_function_true_live_appointment_day()
        elif t == "live_bookings_hour_digitalSlider":
            return ButtonFunction.button_function_true_live_appointment_hour()
        elif t == "live_bookings_minute_digitalSlider":
            return ButtonFunction.button_function_true_live_appointment_minute()
        elif t == "enter_room_display_checkBox":
            return ButtonFunction.button_function_setting_danmu_data()
        elif t in [group_info["Name"] for category in widget.widget_Group_dict.values() for group_info in
                   category.values() if "Name" in group_info]:
            return ButtonFunction.button_function_set_widget_visibility()
        else:
            log_save(obs.LOG_INFO, t)
    else:
        log_save(obs.LOG_INFO, f"控件事件钩子已断开")
        return False
    return False


# --- 设置默认值
def script_defaults(settings):  # 设置其默认值
    """
    调用以设置与脚本关联的默认设置(如果有的话)。为了设置其默认值，您通常会调用默认值函数。
    :param settings:与脚本关联的设置。
    """
    # =================================================================================================================
    # 设置脚本属性=======================================================================================================
    GlobalVariableOfData.script_settings = settings

    if not widget.verification_number_controls:
        return None
    # 检查网络连接（带 TTL 缓存，避免每次按钮刷新都阻塞执行 DNS + SSL 探测）
    now_ts = time.time()
    need_network_check = (
        not GlobalVariableOfData.networkConnectionStatus
        or (now_ts - GlobalVariableOfData._network_checked_at) >= GlobalVariableOfData._network_check_ttl
    )
    if need_network_check:
        network_connection_info = Tools.check_network_connection()
        GlobalVariableOfData.networkConnectionStatus = network_connection_info["connected"]
        if GlobalVariableOfData.networkConnectionStatus:
            log_save(obs.LOG_INFO, f"⭐检查网络连接: {network_connection_info['message']}⭐")
            ssl_verification_info = Tools.check_ssl_verification()
            GlobalVariableOfData.sslVerification = ssl_verification_info['success']
            log_save(obs.LOG_DEBUG, f"🥓[SSL] {ssl_verification_info['message']}")
            GlobalVariableOfData._network_checked_at = now_ts
        else:
            log_save(obs.LOG_ERROR, f"⚠️检查网络连接: {network_connection_info['message']}")
            log_save(obs.LOG_ERROR, f"❌{network_connection_info.get('error', '')}")
            return None

    # 设置控件属性参数（首次初始化或路径未设置时创建目录）
    if not GlobalVariableOfData._dirs_initialized or GlobalVariableOfData.scriptsDataDirpath is None:
        GlobalVariableOfData.scriptsDataDirpath = Path(f"{script_path()}bilibili-live")
        log_save(obs.LOG_INFO, f"║║脚本用户数据文件夹路径：{GlobalVariableOfData.scriptsDataDirpath}")
        GlobalVariableOfData.scriptsUsersConfigFilepath = Path(GlobalVariableOfData.scriptsDataDirpath) / "config.json"
        log_save(obs.LOG_INFO, f"║║脚本用户数据路径：{GlobalVariableOfData.scriptsUsersConfigFilepath}")
        GlobalVariableOfData.scriptsTempDir = Path(GlobalVariableOfData.scriptsDataDirpath) / "temp"
        os.makedirs(GlobalVariableOfData.scriptsTempDir, exist_ok=True)
        GlobalVariableOfData.scriptsLogDir = Path(GlobalVariableOfData.scriptsDataDirpath) / "log"
        os.makedirs(GlobalVariableOfData.scriptsLogDir, exist_ok=True)
        GlobalVariableOfData.danmuLogDir = Path(GlobalVariableOfData.scriptsDataDirpath) / "danmu"
        os.makedirs(GlobalVariableOfData.danmuLogDir, exist_ok=True)
        GlobalVariableOfData.scriptsCacheDir = Path(GlobalVariableOfData.scriptsDataDirpath) / "cache"
        os.makedirs(GlobalVariableOfData.scriptsCacheDir, exist_ok=True)
        GlobalVariableOfData._dirs_initialized = True

    # =================================================================================================================
    # 设置属性集合=======================================================================================================
    psg_unv_name = set()
    widget_visibility_map = get_common_widget_visibility()
    for psg, vis in widget_visibility_map.items():
        if not bool(vis) and psg in widget.props_Collection:
            psg_unv_name |= widget.props_Collection[psg]
    log_save(obs.LOG_INFO, f"关闭显示：{psg_unv_name}")

    if not GlobalVariableOfData.update_widget_for_props_dict:
        GlobalVariableOfData.update_widget_for_props_dict = widget.props_Collection
    log_save(obs.LOG_INFO, f"║║💫更新属性集为{GlobalVariableOfData.update_widget_for_props_dict}的控件")

    # # 设置控件属性
    # widget.Button.startScript.Visible = not GlobalVariableOfData.script_loading_is
    # widget.Button.startScript.Enabled = not GlobalVariableOfData.script_loading_is
    # if not GlobalVariableOfData.script_loading_is:
    #     return True

    update_widget_for_props_name = set()
    for props_name in GlobalVariableOfData.update_widget_for_props_dict:
        update_widget_for_props_name |= GlobalVariableOfData.update_widget_for_props_dict[props_name]
    # =================================================================================================================
    # 设置控件属性=======================================================================================================
    widget_specific_object = widget.Button.top
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Group.account
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = not bool(get_live_status())
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.room
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.liveBroadcastCover
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.liveBroadcastTitle
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.liveBroadcastAnnouncement
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.liveStreamingSection
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.live
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.bookingSend
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.booking
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.danmu
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.danmuDisplayOptions
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.danmuOnOff
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.danmuSend
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Enabled = True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.scriptSet
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.scriptLiveSet
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Group.scriptDanmuSet
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Bool = bool(get_common_widget_visibility().get(widget_specific_object.GroupProps, True))

    widget_specific_object = widget.Button.setWidgetVisibility
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.bottom
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    # 分组框【账号】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.TextBox.loginStatus
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        if get_b_u_c_m().get_default_user_id():
            widget_specific_object.Text = f'{get_default_user_nickname()} 已登录'
        else:
            widget_specific_object.Text = '未登录，请登录后点击【更新账号列表】'
        if get_b_u_c_m().get_default_user_id():
            widget_specific_object.InfoType = obs.OBS_TEXT_INFO_NORMAL
        else:
            widget_specific_object.InfoType = obs.OBS_TEXT_INFO_WARNING

    widget_specific_object = widget.ComboBox.uid
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        widget_specific_object.Text = get_default_user_nickname() if get_b_u_c_m().get_default_user_id() else '添加或选择一个账号登录'
        widget_specific_object.Value = get_b_u_c_m().get_default_user_id() if get_b_u_c_m().get_default_user_id() else '-1'
        widget_specific_object.Dictionary = get_uid_nickname_dict()

    widget_specific_object = widget.Button.login
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_uid_nickname_dict() != {
            '添加或选择一个账号登录': '-1'} else False
        widget_specific_object.Enabled = True if get_uid_nickname_dict() != {'添加或选择一个账号登录': '-1'} else False

    widget_specific_object = widget.Button.accountListUpdate
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True

    widget_specific_object = widget.Button.qrAddAccount
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True

    widget_specific_object = widget.Button.qrPictureDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.accountDelete
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_uid_nickname_dict() != {
            '添加或选择一个账号登录': '-1'} else False
        widget_specific_object.Enabled = True if get_uid_nickname_dict() != {'添加或选择一个账号登录': '-1'} else False

    widget_specific_object = widget.Button.accountBackup
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.accountRestore
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.logout
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    # 分组框【直播间】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.TextBox.roomStatus
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True
        widget_specific_object.Enabled = True
        if get_b_u_c_m().get_default_user_id():
            if get_room_status():
                if get_live_status():
                    widget_specific_object.Text = f"{str(get_room_id())}直播中"
                else:
                    widget_specific_object.Text = f"{str(get_room_id())}未开播"
            else:
                widget_specific_object.Text = "无直播间"
        else:
            widget_specific_object.Text = "未登录"
        if get_b_u_c_m().get_default_user_id():
            if get_room_status():
                if get_live_status():
                    widget_specific_object.InfoType = obs.OBS_TEXT_INFO_NORMAL
                else:
                    widget_specific_object.InfoType = obs.OBS_TEXT_INFO_WARNING
            else:
                widget_specific_object.InfoType = obs.OBS_TEXT_INFO_WARNING
        else:
            widget_specific_object.InfoType = obs.OBS_TEXT_INFO_ERROR

    widget_specific_object = widget.Button.roomOpened
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else (
            not bool(get_room_status())) if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = (not bool(get_room_status())) if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.Button.realNameAuthentication
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.roomCoverView
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.PathBox.roomCover
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = ""

    widget_specific_object = widget.Button.roomCoverUpdate
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.ComboBox.roomCommonTitles
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = get_room_title() if bool(get_room_status()) else ""
        widget_specific_object.Value = "0"
        widget_specific_object.Dictionary = get_common_title4number()

    widget_specific_object = widget.Button.roomTitleChange
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.TextBox.roomNews
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = get_room_news() if bool(get_room_status()) else ""

    widget_specific_object = widget.Button.roomNewsChange
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.ComboBox.roomCommonAreas
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        if get_common_areas():
            common_areas_text = list(get_common_area_id_dict_str4common_area_name_dict_str().keys())[0]
            widget_specific_object.Text = common_areas_text
        else:
            widget_specific_object.Text = "无常用分区"
        if get_common_areas():
            common_areas_value = list(get_common_area_id_dict_str4common_area_name_dict_str().values())[0]
            widget_specific_object.Value = common_areas_value
        else:
            widget_specific_object.Value = "-1"
        widget_specific_object.Dictionary = get_common_area_id_dict_str4common_area_name_dict_str()

    widget_specific_object = widget.Button.roomCommonAreasTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.ComboBox.roomParentArea
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = str(get_area()["parent_area_name"]) if bool(get_area()) else "请选择一级分区"
        widget_specific_object.Value = str(get_area()["parent_area_id"]) if bool(get_area()) else "-1"
        widget_specific_object.Dictionary = get_parent_live_area_name4parent_live_area_id()

    widget_specific_object = widget.Button.roomParentAreaTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.ComboBox.roomSubArea
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = str(get_area()["area_name"]) if bool(get_area()) else "请确认一级分区"
        widget_specific_object.Value = str(get_area()["area_id"]) if bool(get_area()) else "-1"
        widget_specific_object.Dictionary = get_sub_live_area_name4sub_live_area_id()

    widget_specific_object = widget.Button.roomSubAreaTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.Button.bliveWebJump
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    # 分组框【直播】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.Button.liveFaceAuth
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.ComboBox.liveStreamingPlatform
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = not bool(get_live_status())
        if not bool(widget_specific_object.Text):
            widget_specific_object.Text = "直播姬（pc）"
        if not bool(widget_specific_object.Value):
            widget_specific_object.Value = "pc_link"
        widget_specific_object.Dictionary = {
            "直播姬（pc）": "pc_link", "web在线直播": "web_link", "bililink": "android_link"
        }

    widget_specific_object = widget.Button.liveStart
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if (
                    (not get_live_status()) and get_room_status()) else False
        widget_specific_object.Enabled = True if ((not get_live_status()) and get_room_status()) else False

    widget_specific_object = widget.Button.liveRtmpAddressCopy
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if (
                    get_live_status() and get_room_status()) else False
        widget_specific_object.Enabled = True if (get_live_status() and get_room_status()) else False

    widget_specific_object = widget.Button.liveRtmpCodeCopy
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if (
                    get_live_status() and get_room_status()) else False
        widget_specific_object.Enabled = True if (get_live_status() and get_room_status()) else False

    widget_specific_object = widget.Button.liveStop
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if (
                    get_live_status() and get_room_status()) else False
        widget_specific_object.Enabled = True if (get_live_status() and get_room_status()) else False

    # 分组框【直播预约】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.DigitalDisplay.liveBookingsDay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Value = 0
        widget_specific_object.Min = 0
        widget_specific_object.Max = 180
        widget_specific_object.Step = 1

    widget_specific_object = widget.Button.liveBookingsDayTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.DigitalDisplay.liveBookingsHour
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Value = 0
        widget_specific_object.Min = 0
        widget_specific_object.Max = 23
        widget_specific_object.Step = 1

    widget_specific_object = widget.Button.liveBookingsHourTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.DigitalDisplay.liveBookingsMinute
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Value = 6
        widget_specific_object.Min = 5
        widget_specific_object.Max = 59
        widget_specific_object.Step = 1

    widget_specific_object = widget.Button.liveBookingsMinuteTrue
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.CheckBox.liveBookingsDynamic
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Bool = False

    widget_specific_object = widget.TextBox.liveBookingsTitle
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = ""

    widget_specific_object = widget.Button.liveBookingsCreate
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    widget_specific_object = widget.ComboBox.liveBookings
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())
        widget_specific_object.Text = "无直播预约"
        if get_b_u_c_m().get_default_user_id():
            if get_room_status():
                if get_reserve_list():
                    for reserve in get_reserve_list():
                        reserve_name = reserve['reserve_info']['name']
                        reserve_time = datetime.fromtimestamp(reserve['reserve_info']['live_plan_start_time'])
                        widget_specific_object.Text = f"{reserve_name}|{reserve_time}"
                else:
                    widget_specific_object.Text = "无直播预约"
            else:
                widget_specific_object.Text = '⚠️无直播间'
        else:
            widget_specific_object.Text = "⚠️未登录账号"
        if get_b_u_c_m().get_default_user_id():
            if get_room_status():
                if get_reserve_list():
                    for reserve in get_reserve_list():
                        widget_specific_object.Value = str(reserve['reserve_info']['sid'])
                else:
                    widget_specific_object.Value = "-1"
            else:
                widget_specific_object.Value = "-1"
        else:
            widget_specific_object.Value = "-1"
        widget_specific_object.Dictionary = get_reserve_name4reserve_sid()

    widget_specific_object = widget.Button.liveBookingsCancel
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_room_status())
        widget_specific_object.Enabled = bool(get_room_status())

    # 分组框【弹幕】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.DigitalDisplay.danmuNumCommentsClient
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        if get_b_u_c_m().get_default_user_id():
            if not GlobalVariableOfData.danmu_running:
                widget_specific_object.Enabled = True
            else:
                widget_specific_object.Enabled = False
        else:
            widget_specific_object.Enabled = False
        widget_specific_object.Value = int(get_common_danmu_setting()[0]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 50
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuIntervalNumCommentsClient
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        if get_b_u_c_m().get_default_user_id():
            if not GlobalVariableOfData.danmu_running:
                widget_specific_object.Enabled = True
            else:
                widget_specific_object.Enabled = False
        else:
            widget_specific_object.Enabled = False
        widget_specific_object.Value = int(get_common_danmu_setting()[1]) if get_common_danmu_setting() else 0
        widget_specific_object.Min = 0
        widget_specific_object.Max = 3000
        widget_specific_object.Step = 100

    widget_specific_object = widget.CheckBox.enterRoomDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[2]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.medalDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[3]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.medalOtherDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[4]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.medalUnLightDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[5]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.lineBreakDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[6]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.tagAdministratorDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[7]) if get_common_danmu_setting() else False

    widget_specific_object = widget.CheckBox.timestampDisplay
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_danmu_setting()[8]) if get_common_danmu_setting() else False

    widget_specific_object = widget.DigitalDisplay.danmuNumCacheEntries
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[9]) if get_common_danmu_setting() else 2
        widget_specific_object.Min = 2
        widget_specific_object.Max = 30
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuCacheDuration
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[10]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 10
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuFacePictureSize
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[11]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 100
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuFanMedalTextSize
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[12]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 100
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuMessageTextSize
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[13]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 100
        widget_specific_object.Step = 1

    widget_specific_object = widget.DigitalDisplay.danmuTimeTextSize
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Value = int(get_common_danmu_setting()[14]) if get_common_danmu_setting() else 1
        widget_specific_object.Min = 1
        widget_specific_object.Max = 100
        widget_specific_object.Step = 1

    widget_specific_object = widget.Button.settingDanmuData
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.TextBox.danmuWebCss
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Text = get_common_danmu_web_css()

    widget_specific_object = widget.Button.applyDanmuCss
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.TextBox.danmuWssProt
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        if get_b_u_c_m().get_default_user_id():
            if not GlobalVariableOfData.danmu_running:
                widget_specific_object.Enabled = True
            else:
                widget_specific_object.Enabled = False
        else:
            widget_specific_object.Enabled = False
        widget_specific_object.Text = get_common_danmu_web_socket_server_prot()

    widget_specific_object = widget.Button.confirmDanmuWssPort
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.ComboBox.danmuRoom
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Text = str(
            list(get_common_danmu_roomid_dict().keys())[0]) if get_common_danmu_roomid_dict() else ""
        widget_specific_object.Value = str(
            list(get_common_danmu_roomid_dict().values())[0]) if get_common_danmu_roomid_dict() else ""
        widget_specific_object.Dictionary = get_common_danmu_roomid_dict()

    widget_specific_object = widget.Button.addDanmuRoomid
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.Button.delDanmuRoomid
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    # 分组框【弹幕启动】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.Button.startDanmuForwardingService
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.addDanmuBrowser
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.startDanmu
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    widget_specific_object = widget.Button.stopDanmuForwardingService
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.removeDanmuBrowser
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else False
        widget_specific_object.Enabled = False

    widget_specific_object = widget.Button.stopDanmu
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False

    # 分组框【弹幕发送】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.ComboBox.danmuEmoticons
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Enabled = True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Text = ""
        widget_specific_object.Value = ""
        widget_specific_object.Dictionary = get_common_danmu_emoticons() if get_common_danmu_roomid_dict() else {}

    widget_specific_object = widget.Button.mergeEmoticons
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Enabled = True if get_common_danmu_roomid_dict() else False

    widget_specific_object = widget.TextBox.danmuSendText
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Enabled = True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Text = ""

    widget_specific_object = widget.Button.danmuSend
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_common_danmu_roomid_dict() else False
        widget_specific_object.Enabled = True if get_common_danmu_roomid_dict() else False

    # 分组框【脚本设置】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    # 分组框【直播设置】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.CheckBox.linkStreamLiveStart
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_script_setting()[0]) if get_common_script_setting() else False

    widget_specific_object = widget.CheckBox.linkStreamLiveStop
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_script_setting()[1]) if get_common_script_setting() else False

    widget_specific_object = widget.CheckBox.autoFillStreamServer
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_script_setting()[2]) if get_common_script_setting() else False

    # 分组框【弹幕设置】
    # -=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=
    widget_specific_object = widget.CheckBox.resetDanmuSource
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Enabled = True if get_b_u_c_m().get_default_user_id() else False
        widget_specific_object.Bool = bool(get_common_script_setting()[3]) if get_common_script_setting() else False

    widget_specific_object = widget.Button.updateScriptSet
    if widget_specific_object.Name in update_widget_for_props_name:
        widget_specific_object.Visible = False if widget_specific_object.Name in psg_unv_name else bool(
            get_b_u_c_m().get_default_user_id())
        widget_specific_object.Enabled = bool(get_b_u_c_m().get_default_user_id())

    clear_cache()
    return True


# --- 一个名为script_description的函数返回显示给的描述
def script_description():
    """
    调用以检索要在“脚本”窗口中显示给用户的描述字符串。
    """
    if not GlobalVariableOfData.networkConnectionStatus:
        failure_t = "网络不可用"
    elif not widget.verification_number_controls:
        failure_t = "控件构建错误"
    else:
        failure_t = ""
    if failure_t:
        return f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
</head>
<body style="margin:0; padding:12px; background-color:#2b2b2b; color:#e0e0e0; font-family:'Microsoft YaHei', sans-serif; display:flex; justify-content:center; align-items:center; height:100vh;">
<div style="display:flex; align-items:center; background-color:rgba(255,193,7,0.1); border:1px solid rgba(255,193,7,0.3); padding:12px 20px; max-width:300px;">
    <div style="font-size:20px; color:#ffc107; margin-right:12px;">⚠</div>
    <div style="color:#ffc107; font-weight:600; font-size:16px;">{failure_t}</div>
</div>
</body>
</html>
"""
    else:
        return f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
</head>
<body style="margin:0; padding:12px; background-color:#2b2b2b; color:#e0e0e0; font-family:'Microsoft YaHei', sans-serif;">
<div style="background-color:#3a3a3a; border:1px solid #555; border-radius:8px; padding:16px; max-width:100%;">
    <h1 style="color:#ffd700; font-size:18px; margin:0 0 8px 0; text-align:center; padding-bottom:8px; border-bottom:1px solid #555; border-radius:0;">
        脚本使用提示</h1>
    <!-- 版本信息 -->
    <div style="text-align:center; margin-bottom:12px; color:#a0a0a0; font-size:14px;">
        bilibili_live_Anchor脚本版本：{script_version}
    </div>
    <div style="background-color:rgba(255,215,0,0.1); border:1px solid rgba(255,215,0,0.3); border-radius:5px; padding:8px 12px; margin-bottom:12px;">
        <p style="color:#ffd700; margin:0; display:flex; align-items:center;">
            <span style="margin-right:8px;">⚠</span>
            {script_path()}
        </p>
    </div>
    <div style="margin-bottom:12px;">
        <div style="display:flex; align-items:center; margin-bottom:8px; padding:6px;">
            <span style="margin-right:8px;">⟳</span>
            <span>点击<span style="color:#4cd964; font-weight:bold;">重新载入脚本</span>按钮更新脚本</span>
        </div>
        <div style="background-color:rgba(238,67,67,0.1); border:1px solid rgba(238,67,67,0.3); border-radius:5px; padding:8px 12px; margin:12px 0; display:flex; align-items:center;">
            <span style="margin-right:8px;">ⓘ</span>
            <span>请使用<strong style="color:#ee4343;">管理员权限</strong>运行OBS</span>
        </div>
    </div>
    <div style="text-align:center; margin-top:16px;">
        <a href="https://github.com/lanyangyin/OBSscripts-bilibili-live/issues"
           style="display:inline-block; padding:6px 12px; margin:0 4px; background-color:#333; color:#e0e0e0; text-decoration:none; border-radius:4px; border:1px solid #444;">GitHub问题反馈</a>
        <a href="https://message.bilibili.com/#/whisper/mid143474500"
           style="display:inline-block; padding:6px 12px; margin:0 4px; background-color:#4a4a4a; color:#e0e0e0; text-decoration:none; border-radius:4px; border:1px solid #666;">B站私信提问</a>
    </div>
</div>
</body>
</html>
    """


# --- 一个名为script_load的函数将在启动时调用
def script_load(settings):
    """
    在脚本启动时调用与脚本相关的特定设置。所提供的设置参数通常不用于由用户设置的设置;
    相反，该参数用于脚本中可能使用的任何额外的内部设置数据。
    :param settings:与脚本关联的设置。
    """
    log_save(obs.LOG_INFO, "已载入: bilibili_live")

    # 注册事件回调
    log_save(obs.LOG_INFO, "开始监视obs事件")
    obs.obs_frontend_add_event_callback(trigger_frontend_event)
    # obs_data_t 类型的数据对象。这个数据对象可以用来存储和管理设置项，例如场景、源或过滤器的配置信息
    # settings = obs.obs_data_create()


# 控件状态更新时调用
def script_update(settings):
    """
    当用户更改了脚本的设置(如果有的话)时调用。
    这里更改控件属性不会实时显示，
    不要在这里控制控件的【可见】、【可用】、【值】和【名称】
    :param settings:与脚本关联的设置。
    """
    # log_save(obs.LOG_INFO, "╔════监测到控件数据变动════╗")
    # log_save(obs.LOG_INFO, "║    监测到控件数据变动    ║")
    # log_save(obs.LOG_INFO, "╚════监测到控件数据变动════╝")
    return True


# --- 一个名为script_properties的函数定义了用户可以使用的属性
def script_properties():  # 建立控件
    """
    在脚本控制台中建立控件
    调用以定义与脚本关联的用户属性。这些属性用于定义如何向用户显示设置属性。
    通常用于自动生成用户界面小部件，也可以用来枚举特定设置的可用值或有效值。
    Returns:通过 obs_properties_create() 创建的 Obs_properties_t 对象
    obs_properties_t 类型的属性对象。这个属性对象通常用于枚举 libobs 对象的可用设置，
    """
    log_save(obs.LOG_INFO, f"")
    log_save(obs.LOG_INFO, f"╔{'═' * 20}构造控件体 开始{'═' * 20}╗")
    # 网络连通
    if not GlobalVariableOfData.networkConnectionStatus:
        return None
    # 创建一个 OBS 属性集对象，他将包含所有控件对应的属性对象
    props_dict = {"props": obs.obs_properties_create()}
    """控件属性集的字典，仅在这里赋值一次，避免重复赋值导致溢出或者obs崩溃"""
    for props_name in widget.props_Collection:
        props_dict[props_name] = obs.obs_properties_create()

    for w in widget.get_sorted_controls():
        # 获取按载入次序排序的所有控件列表
        if w.ControlType == "CheckBox":
            # 添加复选框控件
            log_save(obs.LOG_INFO, f"复选框控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_bool(props_dict[w.Props], w.Name, w.Description)
        elif w.ControlType == "DigitalDisplay":
            # 添加数字控件
            log_save(obs.LOG_INFO, f"数字框控件: {w.Name} 【{w.Description}】")
            if w.Type == "ThereIsASlider":  # 是否为数字控件添加滑动条
                w.Obj = obs.obs_properties_add_int_slider(props_dict[w.Props], w.Name, w.Description, w.Min, w.Max,
                                                          w.Step)
            else:
                w.Obj = obs.obs_properties_add_int(props_dict[w.Props], w.Name, w.Description, w.Min, w.Max, w.Step)
            obs.obs_property_int_set_suffix(w.Obj, w.Suffix)
        elif w.ControlType == "TextBox":
            # 添加文本框控件
            log_save(obs.LOG_INFO, f"文本框控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_text(props_dict[w.Props], w.Name, w.Description, w.Type)
            if w.LongDescription:
                obs.obs_property_set_long_description(w.Obj, w.LongDescription)

        elif w.ControlType == "Button":
            # 添加按钮控件
            log_save(obs.LOG_INFO, f"按钮控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_button(props_dict[w.Props], w.Name, w.Description, w.Callback)
            obs.obs_property_button_set_type(w.Obj, w.Type)
            if w.Type == obs.OBS_BUTTON_URL:  # 是否为链接跳转按钮
                obs.obs_property_button_set_url(w.Obj, w.Url)
        elif w.ControlType == "ComboBox":
            # 添加组合框控件
            log_save(obs.LOG_INFO, f"组合框控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_list(props_dict[w.Props], w.Name, w.Description, w.Type,
                                                obs.OBS_COMBO_FORMAT_STRING)
            if w.LongDescription:
                obs.obs_property_set_long_description(w.Obj, w.LongDescription)
        elif w.ControlType == "PathBox":
            # 添加路径对话框控件
            log_save(obs.LOG_INFO, f"路径对话框控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_path(props_dict[w.Props], w.Name, w.Description, w.Type, w.Filter,
                                                w.StartPath)
        elif w.ControlType == "Group":
            # 分组框控件
            log_save(obs.LOG_INFO, f"分组框控件: {w.Name} 【{w.Description}】")
            w.Obj = obs.obs_properties_add_group(props_dict[w.Props], w.Name, w.Description, w.Type,
                                                 props_dict[w.GroupProps])

        if w.ModifiedIs and w.Obj is not None:
            log_save(obs.LOG_INFO, f"为{w.ControlType}: 【{w.Description}】添加钩子函数")
            obs.obs_property_set_modified_callback(w.Obj, lambda ps, p, st, name=w.Name: property_modified(name))

    GlobalVariableOfData.props_dict = props_dict
    # 更新UI界面数据#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*#*
    update_ui_interface_data()
    log_save(obs.LOG_INFO, f"╚{'═' * 20}构造控件体 结束{'═' * 20}╝")
    log_save(obs.LOG_INFO, f"")
    return props_dict["props"]


def update_ui_interface_data():
    """
    更新UI界面数据
    Returns:
    """
    if GlobalVariableOfData.script_settings is None:
        return False
    for w in widget.get_sorted_controls():
        if w.Obj is None:
            continue
        if w.Props in GlobalVariableOfData.update_widget_for_props_dict:
            if w.Name in GlobalVariableOfData.update_widget_for_props_dict[w.Props]:
                if obs.obs_property_visible(w.Obj) != w.Visible:
                    obs.obs_property_set_visible(w.Obj, w.Visible)
                if obs.obs_property_enabled(w.Obj) != w.Enabled:
                    obs.obs_property_set_enabled(w.Obj, w.Enabled)

                if w.ControlType == "CheckBox":
                    if obs.obs_data_get_bool(GlobalVariableOfData.script_settings, w.Name) != w.Bool:
                        obs.obs_data_set_bool(GlobalVariableOfData.script_settings, w.Name, w.Bool)
                elif w.ControlType == "DigitalDisplay":
                    if w.Min != obs.obs_property_int_min(w.Obj) or w.Max != obs.obs_property_int_max(
                            w.Obj) or w.Step != obs.obs_property_int_step(w.Obj):
                        obs.obs_property_int_set_limits(w.Obj, w.Min, w.Max, w.Step)
                    if obs.obs_data_get_int(GlobalVariableOfData.script_settings, w.Name) != w.Value:
                        obs.obs_data_set_int(GlobalVariableOfData.script_settings, w.Name, w.Value)
                elif w.ControlType == "TextBox":
                    if w.Type == obs.OBS_TEXT_INFO:
                        if obs.obs_property_text_info_type(w.Obj) != w.InfoType:
                            obs.obs_property_text_set_info_type(w.Obj, w.InfoType)
                    text_val = w.Text if w.Text is not None else ""
                    if obs.obs_data_get_string(GlobalVariableOfData.script_settings, w.Name) != text_val:
                        obs.obs_data_set_string(GlobalVariableOfData.script_settings, w.Name, text_val)
                elif w.ControlType == "Button":
                    pass
                elif w.ControlType == "ComboBox":
                    combo_box_option_dictionary = {}
                    for idx in range(obs.obs_property_list_item_count(w.Obj)):
                        combo_box_option_dictionary_key = obs.obs_property_list_item_name(w.Obj, idx)
                        combo_box_option_dictionary_value = obs.obs_property_list_item_string(w.Obj, idx)
                        combo_box_option_dictionary[combo_box_option_dictionary_key] = combo_box_option_dictionary_value
                    if w.Dictionary != combo_box_option_dictionary:
                        obs.obs_property_list_clear(w.Obj)
                        for dict_key, dict_val in w.Dictionary.items():
                            if dict_key != w.Text:
                                obs.obs_property_list_add_string(
                                    w.Obj, str(dict_key), str(dict_val)
                                )
                            else:
                                obs.obs_property_list_insert_string(w.Obj, 0, str(w.Text), str(w.Value))
                    item_count = obs.obs_property_list_item_count(w.Obj)
                    if w.Type == obs.OBS_COMBO_TYPE_EDITABLE:
                        target_text = w.Text if w.Text is not None else (
                            obs.obs_property_list_item_name(w.Obj, 0) if item_count > 0 else ""
                        )
                        if target_text is None:
                            target_text = ""
                        if obs.obs_data_get_string(GlobalVariableOfData.script_settings, w.Name) != target_text:
                            obs.obs_data_set_string(
                                GlobalVariableOfData.script_settings, w.Name, str(target_text)
                            )
                    elif w.Type == obs.OBS_COMBO_TYPE_LIST:
                        target_val = None
                        if w.Value is not None and str(w.Value) in (str(v) for v in w.Dictionary.values()):
                            target_val = str(w.Value)
                        elif item_count > 0:
                            target_val = obs.obs_property_list_item_string(w.Obj, 0)
                        if target_val is None:
                            target_val = ""
                        if obs.obs_data_get_string(GlobalVariableOfData.script_settings, w.Name) != target_val:
                            obs.obs_data_set_string(
                                GlobalVariableOfData.script_settings, w.Name, str(target_val)
                            )
                elif w.ControlType == "PathBox":
                    path_val = w.Text if w.Text is not None else ""
                    if obs.obs_data_get_string(GlobalVariableOfData.script_settings, w.Name) != path_val:
                        obs.obs_data_set_string(GlobalVariableOfData.script_settings, w.Name, path_val)
                elif w.ControlType == "Group":
                    if w.Type == obs.OBS_GROUP_CHECKABLE:
                        if obs.obs_data_get_bool(GlobalVariableOfData.script_settings, w.Name) != w.Bool:
                            obs.obs_data_set_bool(GlobalVariableOfData.script_settings, w.Name, w.Bool)
    return True


def script_unload():
    """
    在脚本被卸载时调用。
    """
    # 停止仍在运行的弹幕转发服务与线程，释放端口
    ButtonFunction._stop_danmu_service_sync()
    # 注销事件回调
    log_save(obs.LOG_INFO, "┌——停止监视obs事件——┐")
    log_save(obs.LOG_INFO, "│  停止监视obs事件  │")
    log_save(obs.LOG_INFO, "└——停止监视obs事件——┘")
    obs.obs_frontend_remove_event_callback(trigger_frontend_event)
    # 关闭 HTTP 连接池
    Tools.close_http_sessions()
    log_save(obs.LOG_INFO, "╔══已卸载: bilibili-live══╗")
    log_save(obs.LOG_INFO, "║  已卸载: bilibili-live  ║")
    log_save(obs.LOG_INFO, "╚══已卸载: bilibili-live══╝")
    # 保存日志文件
    log_save(obs.LOG_INFO, "==保存日志文件==")
    log_save(obs.LOG_INFO, f"{'═' * 120}\n")
    try:
        log_dir = Path(GlobalVariableOfData.scriptsLogDir) if GlobalVariableOfData.scriptsLogDir else (
            Path(f"{script_path()}bilibili-live") / "log"
        )
        log_dir.mkdir(parents=True, exist_ok=True)

        new_log_filename = f"{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
        new_log_path = log_dir / new_log_filename

        with open(new_log_path, "w", encoding="utf-8") as f:
            f.write(GlobalVariableOfData.get_log_recording())

        log_num_max = 100
        log_files = sorted(
            [f for f in log_dir.iterdir() if f.is_file() and f.suffix.lower() == '.log'],
            key=lambda x: x.stat().st_mtime,
            reverse=True
        )
        if len(log_files) > log_num_max:
            for old_file in log_files[log_num_max:]:
                try:
                    old_file.unlink()
                except OSError:
                    pass
    except Exception as e:
        obs.script_log(obs.LOG_WARNING, f"保存日志文件失败: {e}")


class ButtonFunction:
    """按钮回调函数"""

    @staticmethod
    def _refresh_ui(props_dict: Optional[Dict[str, Set[str]]] = None) -> None:
        """统一刷新脚本控件默认值与 UI 显示"""
        GlobalVariableOfData.update_widget_for_props_dict = (
            props_dict if props_dict is not None else widget.props_Collection
        )
        log_save(obs.LOG_INFO, "更新控件配置信息")
        script_defaults(GlobalVariableOfData.script_settings)
        log_save(obs.LOG_INFO, "更新控件UI")
        update_ui_interface_data()
        GlobalVariableOfData.update_widget_for_props_dict = widget.props_Collection

    @staticmethod
    def _get_active_room_id() -> Optional[int]:
        """优先复用已缓存的直播间 ID，避免每次操作额外请求 highlight 接口"""
        room_id = get_room_id()
        if room_id:
            return int(room_id)
        b_s_a_m = get_b_s_a_m()
        if b_s_a_m:
            res = b_s_a_m.get_room_highlight_info()
            if res and res.get("success") and res.get("data") and res["data"].get("room_id"):
                return int(res["data"]["room_id"])
        return None

    @staticmethod
    def _stop_danmu_service_sync() -> bool:
        """立即停止弹幕转发服务与后台线程（供按钮与 script_unload 共用）"""
        was_active = bool(GlobalVariableOfData.danmu_run_status or GlobalVariableOfData.danmu_running)
        GlobalVariableOfData.danmu_running = False
        if GlobalVariableOfData.cdm is not None:
            try:
                GlobalVariableOfData.cdm.stop()
            except Exception as e:
                log_save(obs.LOG_WARNING, f"停止弹幕客户端异常: {e}")
        if GlobalVariableOfData.ws_server is not None:
            try:
                GlobalVariableOfData.ws_server.stop_server()
            except Exception as e:
                log_save(obs.LOG_WARNING, f"停止弹幕 WebSocket 服务异常: {e}")
        thread = GlobalVariableOfData.server_thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=3)
            if not thread.is_alive():
                GlobalVariableOfData.server_thread = None
                GlobalVariableOfData.danmu_run_status = False
        return was_active

    @staticmethod
    def button_function_start_script(*args):
        GlobalVariableOfData.script_loading_is = True
        ButtonFunction._refresh_ui(widget.props_Collection)
        return True

    @staticmethod
    def button_function_login(*args):
        """
        登录并刷新控件状态
        """
        GlobalVariableOfData.script_loading_is = True
        uid = obs.obs_data_get_string(GlobalVariableOfData.script_settings, widget.ComboBox.uid.Name)
        if not uid or uid in ["-1"]:
            log_save(obs.LOG_WARNING, "请添加或选择一个账号登录")
            return False
        log_save(obs.LOG_INFO, f"即将登录的账号：{uid}")
        try:
            uid = str(uid)
            log_save(obs.LOG_INFO, f"尝试登录用户: {uid}")
            res = get_b_u_c_m().set_default_user(uid)
            if not res.get("success"):
                log_save(obs.LOG_ERROR, f"用户 {uid} 登录失败: {res.get('message', '')}")
                return False
            log_save(obs.LOG_INFO, f"用户 {uid} 登录成功")
        except ValueError as e:
            log_save(obs.LOG_ERROR, f"参数错误: {str(e)}")
            raise
        except Exception as e:
            log_save(obs.LOG_WARNING, f"登录过程异常: {str(e)}")
            raise RuntimeError("登录服务暂时不可用") from e

        clear_cache()
        ButtonFunction._refresh_ui(widget.props_Collection)
        return True

    @staticmethod
    def button_function_update_account_list(*args):
        """
        更新账号列表
        """
        clear_cache()
        target_props = (
            widget.props_Collection
            if widget.ComboBox.uid.Dictionary == {'添加或选择一个账号登录': '-1'}
            else {"account_props": widget.props_Collection["account_props"]}
        )
        ButtonFunction._refresh_ui(target_props)
        return True

    @staticmethod
    def button_function_qr_add_account(*args):
        """
        二维码添加账号（使用 Session 跟随重定向获取完整 Cookie，并补全 buvid3/b_nut）
        """
        # 如果已有二维码图片，则显示并返回
        if GlobalVariableOfData.loginQRCodePillowImg:
            return ButtonFunction.button_function_show_qr_picture()

        # 1. 申请登录二维码
        log_save(obs.LOG_INFO, "正在申请登录二维码...")
        gen_result = get_b_l_i_r().generate()
        if not gen_result["success"]:
            log_save(obs.LOG_ERROR, f"申请二维码失败: {gen_result.get('error', '未知错误')}")
            return False

        url = gen_result["data"]["url"]
        qrcode_key = gen_result["data"]["qrcode_key"]
        log_save(obs.LOG_INFO, f"获取登录二维码链接: {url}")
        log_save(obs.LOG_INFO, f"获取登录二维码密钥: {qrcode_key}")

        # 生成二维码并保存
        qr = Tools.qr_text8pil_img(url)
        GlobalVariableOfData.loginQRCodePillowImg = qr["img"]
        log_save(obs.LOG_INFO, f"\n\n{qr['str']}")
        log_save(obs.LOG_INFO, "字符串二维码已输出，如果乱码或者扫描不上，建议再次点击 按钮【二维码添加账号】获取图片")

        # 2. 首次轮询（获取初始状态）
        log_save(obs.LOG_INFO, "开始轮询登录状态")
        poll_result = get_b_l_i_r().poll(qrcode_key)
        if poll_result["success"]:
            scan_code = poll_result["data"].get("scan_code")
            status_desc = poll_result["data"].get("status_description", "未知状态")
            log_save(obs.LOG_INFO, f"当前扫码状态: {status_desc} (code={scan_code})")
            GlobalVariableOfData.loginQrCodeReturn = poll_result["data"]
        else:
            log_save(obs.LOG_ERROR, f"轮询失败: {poll_result.get('error', '未知错误')}")
            return False

        # 3. 定义轮询回调函数（内部使用）
        def check_poll():
            nonlocal qrcode_key
            should_stop = False
            try:
                poll_result = get_b_l_i_r().poll(qrcode_key)
                if not poll_result["success"]:
                    log_save(obs.LOG_ERROR, f"轮询请求失败: {poll_result.get('error', '')}")
                    should_stop = True
                    return

                data = poll_result["data"]
                scan_code = data.get("scan_code")
                status_desc = data.get("status_description", "未知状态")
                log_save(obs.LOG_DEBUG, f"当前扫码状态: {status_desc} (code={scan_code})")
                GlobalVariableOfData.loginQrCodeReturn = data

                if scan_code == 0:
                    login_url = data.get("login_url", "")
                    if not login_url:
                        log_save(obs.LOG_ERROR, "登录成功但未返回回调 URL")
                        should_stop = True
                        return

                    log_save(obs.LOG_INFO, "正在通过重定向链获取完整 Cookie...")

                    with requests.Session() as session:
                        session.headers.update({
                            'User-Agent': _DEFAULT_BROWSER_UA,
                            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
                            'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
                            'Connection': 'keep-alive',
                            'Upgrade-Insecure-Requests': '1',
                            'Sec-Fetch-Dest': 'document',
                            'Sec-Fetch-Mode': 'navigate',
                            'Sec-Fetch-Site': 'cross-site',
                            'Sec-Fetch-User': '?1',
                            'Cache-Control': 'max-age=0',
                            'Referer': 'https://passport.bilibili.com/',
                            'Origin': 'https://passport.bilibili.com'
                        })

                        log_request("请求1", "GET", login_url, session.headers)
                        resp1 = session.get(
                            login_url,
                            allow_redirects=False,
                            verify=GlobalVariableOfData.sslVerification,
                            timeout=10
                        )
                        log_response("响应1", resp1)

                        if resp1.status_code in (301, 302, 303, 307, 308):
                            location = resp1.headers.get('Location')
                            if location:
                                log_request("请求2", "GET", location, session.headers)
                                resp2 = session.get(
                                    location,
                                    allow_redirects=True,
                                    verify=GlobalVariableOfData.sslVerification,
                                    timeout=10
                                )
                                log_response("响应2", resp2)
                            else:
                                log_save(obs.LOG_ERROR, "重定向响应缺少 Location 头")
                                should_stop = True
                                return
                        else:
                            parsed = urllib.parse.urlparse(login_url)
                            query = urllib.parse.parse_qs(parsed.query)
                            gourl = query.get('gourl', ['https://www.bilibili.com'])[0]
                            log_request("请求2", "GET", gourl, session.headers)
                            resp2 = session.get(
                                gourl,
                                allow_redirects=True,
                                verify=GlobalVariableOfData.sslVerification,
                                timeout=10
                            )
                            log_response("响应2", resp2)

                        cookies_dict = session.cookies.get_dict()

                    log_save(obs.LOG_INFO, f"获取到的完整 Cookies 键: {list(cookies_dict.keys())}")

                    cookies = {
                        'DedeUserID': cookies_dict.get('DedeUserID', ''),
                        'DedeUserID__ckMd5': cookies_dict.get('DedeUserID__ckMd5', ''),
                        'SESSDATA': cookies_dict.get('SESSDATA', ''),
                        'bili_jct': cookies_dict.get('bili_jct', ''),
                        'buvid3': cookies_dict.get('buvid3', ''),
                        'b_nut': cookies_dict.get('b_nut', ''),
                    }
                    for k, v in cookies_dict.items():
                        if k not in cookies:
                            cookies[k] = v

                    # 若缺少 buvid3 或 b_nut，自动通过 ImproveCookies 补全
                    if not cookies.get('buvid3') or not cookies.get('b_nut'):
                        try:
                            buvid_res = get_i_c().fetch_buvid3_and_bnut()
                            if buvid_res.get("success") and buvid_res.get("data"):
                                cookies['buvid3'] = cookies.get('buvid3') or buvid_res['data'].get('buvid3', '')
                                cookies['b_nut'] = cookies.get('b_nut') or buvid_res['data'].get('b_nut', '')
                            if not cookies.get('buvid3'):
                                spi_res = get_i_c().get_buvid_info()
                                if spi_res.get("success") and spi_res.get("data"):
                                    cookies['buvid3'] = spi_res['data'].get('b_3', '')
                        except Exception as supplement_err:
                            log_save(obs.LOG_WARNING, f"补全 buvid3/b_nut 失败: {supplement_err}")

                    # 统一对关键 Cookie 字段做 URL 解码，避免更新旧账号或新增账号时出现二次编码
                    for field_name in ('SESSDATA', 'DedeUserID__ckMd5', 'bili_jct', 'buvid3', 'b_nut'):
                        if cookies.get(field_name):
                            cookies[field_name] = urllib.parse.unquote(cookies[field_name])

                    required_basic = ['DedeUserID', 'SESSDATA', 'bili_jct']
                    missing = [k for k in required_basic if not cookies.get(k)]
                    if missing:
                        log_save(obs.LOG_ERROR, f"提取的 Cookie 不完整，缺少: {', '.join(missing)}")
                        log_save(obs.LOG_INFO, f"当前已获取 Cookie 键: {list(cookies.keys())}")
                        should_stop = True
                        return

                    uid = str(cookies['DedeUserID'])
                    log_save(obs.LOG_INFO, f"✅ 扫码登录成功，用户ID: {uid}")

                    all_users = [u["user_id"] for u in get_b_u_c_m().get_all_users().get("data", {}).get("users", [])]
                    if uid in all_users:
                        get_b_u_c_m().update_user(cookies, False)
                        log_save(obs.LOG_INFO, f"用户 {uid} 已更新")
                    else:
                        add_res = get_b_u_c_m().add_user(cookies)
                        if add_res.get("success"):
                            log_save(obs.LOG_INFO, f"用户 {uid} 已添加")
                        else:
                            log_save(obs.LOG_ERROR, f"添加用户 {uid} 失败: {add_res.get('message', '')}")
                        if not get_b_u_c_m().get_default_user_id():
                            get_b_u_c_m().set_default_user(uid)

                    GlobalVariableOfData.loginQRCodePillowImg = None
                    clear_cache()
                    should_stop = True
                    return

                elif scan_code == 86038:
                    log_save(obs.LOG_WARNING, "二维码已失效")
                    GlobalVariableOfData.loginQRCodePillowImg = None
                    should_stop = True
                    return

            except Exception as e:
                log_save(obs.LOG_ERROR, f"轮询回调异常: {str(e)}")
                should_stop = True
            finally:
                if should_stop:
                    obs.remove_current_callback()

        # 4. 启动定时器（每秒轮询一次）
        obs.timer_add(check_poll, 1000)
        clear_cache()
        return True

    @staticmethod
    def button_function_show_qr_picture(*args):
        """
        显示二维码图片
        """
        if GlobalVariableOfData.loginQRCodePillowImg:
            log_save(obs.LOG_INFO, f"有可展示的登录二维码图片，展示登录二维码图片")
            GlobalVariableOfData.loginQRCodePillowImg.show()
            return True
        else:
            log_save(obs.LOG_WARNING, f"没有可展示的登录二维码图片，请点击按钮 【二维码添加账号】创建")
            return False

    @staticmethod
    def button_function_del_user(*args):
        """
        删除用户
        """
        uid = obs.obs_data_get_string(GlobalVariableOfData.script_settings, 'uid_comboBox')
        if not uid or uid in ["-1"]:
            log_save(obs.LOG_ERROR, "请选择一个账号")
            return False
        log_save(obs.LOG_INFO, f"即将删除的账号：{uid}")
        was_default = (str(get_b_u_c_m().get_default_user_id()) == str(uid))
        if was_default:
            get_b_u_c_m().clear_default_user()
        get_b_u_c_m().delete_user(uid)

        clear_cache()
        target_props = (
            widget.props_Collection
            if was_default
            else {"account_props": widget.props_Collection["account_props"]}
        )
        ButtonFunction._refresh_ui(target_props)
        return True

    @staticmethod
    def button_function_backup_users(*args):
        """
        备份用户
        """
        pass

    @staticmethod
    def button_function_restore_user(*args):
        """
        恢复用户
        """
        pass

    @staticmethod
    def button_function_logout(*args):
        """
        登出
        """
        default_uid = get_b_u_c_m().get_default_user_id()
        if not default_uid:
            log_save(obs.LOG_ERROR, "未登陆账号")
            return False
        log_save(obs.LOG_INFO, f"即将登出的账号：{default_uid}")
        clear_default_user_result = get_b_u_c_m().clear_default_user()
        log_save(obs.LOG_INFO, f"{clear_default_user_result['message']}")
        clear_cache()
        ButtonFunction._refresh_ui(widget.props_Collection)
        return True

    @staticmethod
    def button_function_opened_room(*args):
        """创建直播间"""
        b_csrf_a = get_b_csrf_a()
        if not b_csrf_a:
            log_save(obs.LOG_ERROR, "未登录账号，无法开通直播间")
            return False
        create_live_room_return = b_csrf_a.create_live_room()
        log_save(obs.LOG_INFO, f"开通直播间返回值: {create_live_room_return}")
        code = create_live_room_return.get("api_code", -1)
        message = create_live_room_return.get("message", "未知错误")
        if code == 0:
            room_id = (create_live_room_return.get("data") or {}).get("roomID", "")
            if not room_id:
                log_save(obs.LOG_INFO, "API返回了空房间号")
            log_save(obs.LOG_INFO, str(room_id))
        elif code == 1531193016:
            log_save(obs.LOG_INFO, "已经创建过直播间")
        elif code == -802:
            log_save(obs.LOG_INFO, "未实名认证，请使用B站手机端登陆账号扫码认证")
            ButtonFunction.button_function_real_name_authentication()
        else:
            log_save(obs.LOG_INFO, f"开通直播间失败: {message} (代码: {code})")

        clear_cache()
        return True

    @staticmethod
    def button_function_real_name_authentication(*args):
        """实名认证"""
        uid = get_b_u_c_m().get_default_user_id()
        log_save(obs.LOG_INFO, f"获取登录用户的uid：{uid}")
        if uid:
            qr_url = f"https://account.bilibili.com/h5/account-h5/middle-redirect?mid={uid}"
            log_save(obs.LOG_INFO, f"获取实名认证的链接：{qr_url}")
            qr = Tools.qr_text8pil_img(qr_url)
            qr['img'].show()
        else:
            log_save(obs.LOG_ERROR, "未登录")
        return False

    @staticmethod
    def button_function_check_room_cover(*args):
        """
        查看直播间封面
        """
        base_info = get_room_base_info()
        room_cover_url = (base_info or {}).get("cover", "")
        log_save(obs.LOG_INFO, f"║║登录账户 的 直播间封面链接：{room_cover_url}")
        if not room_cover_url:
            log_save(obs.LOG_WARNING, "未获取到直播间封面链接")
            return False

        headers = {'User-Agent': _DEFAULT_BROWSER_UA}
        img_res = Tools.url2pillow_image(room_cover_url, headers, GlobalVariableOfData.sslVerification)
        room_cover_pillow_img = img_res.get("PilImg") if img_res else None
        if room_cover_pillow_img is None:
            log_save(obs.LOG_ERROR, f"下载直播间封面失败: {img_res.get('Message', '') if img_res else '未知错误'}")
            return False
        log_save(obs.LOG_INFO, f"显示16:9封面，格式: {room_cover_pillow_img.format}，尺寸: {room_cover_pillow_img.size}")
        room_cover_pillow_img.show()
        return False

    @staticmethod
    def button_function_update_room_cover(*args):
        """上传直播间封面"""
        b_csrf_a = get_b_csrf_a()
        if not b_csrf_a:
            log_save(obs.LOG_ERROR, "未登录账号，无法上传直播间封面")
            return False
        widget.PathBox.roomCover.Text = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.PathBox.roomCover.Name
        )
        log_save(obs.LOG_INFO, f"获得图片文件：{widget.PathBox.roomCover.Text}")
        if not widget.PathBox.roomCover.Text:
            log_save(obs.LOG_WARNING, "未获取到图片")
            return False

        try:
            with Image.open(widget.PathBox.roomCover.Text) as pil_image:
                log_save(obs.LOG_INFO, f"图片文件PIL_Image实例化，当前文件大小(宽X高)：{pil_image.size}")
                pil_image1609 = Tools.pil_image2central_proportion_cutting(pil_image, 16 / 9)
            pil_image1609_w, _ = pil_image1609.size
            log_save(obs.LOG_INFO, f"图片16:9裁切后大小(宽X高)：{pil_image1609.size}")
            if pil_image1609_w > 1020:
                pil_image1609 = Tools.pil_image2zooming(pil_image1609, 4, target_width=1020)
                log_save(obs.LOG_INFO, f"限制宽<=1020，进行缩放，缩放后大小：{pil_image1609.size}")
            log_save(obs.LOG_INFO, "图片二进制化")
            cover_binary = Tools.pil_image2binary(pil_image1609, img_format="JPEG", compress_level=0)
        except Exception as e:
            log_save(obs.LOG_ERROR, f"处理封面图片失败：{e}")
            return False

        upload_cover_return = b_csrf_a.upload_cover(cover_binary)
        log_save(obs.LOG_INFO, f"上传封面返回：{upload_cover_return}")
        if not upload_cover_return.get("success"):
            log_save(obs.LOG_ERROR, f"上传封面失败：{upload_cover_return.get('message', '')}")
            return False

        log_save(obs.LOG_INFO, "展示16:9图片")
        pil_image1609.show()
        cover_url = (upload_cover_return.get('data') or {}).get('location', '')
        if not cover_url:
            log_save(obs.LOG_ERROR, "上传封面成功但未返回封面链接")
            return False
        log_save(obs.LOG_INFO, f"获得封面链接：{cover_url}")
        update_cover_return = b_csrf_a.update_cover(cover_url)
        log_save(obs.LOG_INFO, f"更改封面返回：{update_cover_return}")
        if update_cover_return.get("success"):
            log_save(obs.LOG_INFO, "更改封面成功")
        else:
            log_save(obs.LOG_ERROR, f"更改封面失败：{update_cover_return.get('message', '')}")
            return False

        clear_cache()
        return True

    @staticmethod
    def button_function_face_auth(*args):
        """展示人脸认证的二维码"""
        uid = get_b_u_c_m().get_default_user_id()
        log_save(obs.LOG_INFO, f"获取登录用户的uid：{uid}")
        if uid:
            qr_url = f"https://www.bilibili.com/blackboard/live/face-auth-middle.html?source_event=400&mid={uid}"
            log_save(obs.LOG_INFO, f"获取人脸认证的链接：{qr_url}")
            qr = Tools.qr_text8pil_img(qr_url)
            qr['img'].show()
        else:
            log_save(obs.LOG_ERROR, "未登录")
        return False

    @staticmethod
    def button_function_change_live_room_title(*args):
        """
        更改直播间标题
        """
        b_csrf_a = get_b_csrf_a()
        room_id = ButtonFunction._get_active_room_id()
        if not b_csrf_a or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法更改直播间标题")
            return False
        room_title = obs.obs_data_get_string(GlobalVariableOfData.script_settings,
                                             widget.ComboBox.roomCommonTitles.Name)
        turn_title_return = b_csrf_a.change_room_title(room_id, room_title)
        log_save(obs.LOG_INFO, f"更改直播间标题返回消息：{turn_title_return}")
        if turn_title_return.get('success'):
            log_save(obs.LOG_INFO, f"直播间标题更改成功: {room_title}")
        else:
            log_save(obs.LOG_INFO, f"直播间标题更改失败{turn_title_return.get('message', '')}")
            return False
        get_c_d_m().add_data(get_b_u_c_m().get_default_user_id(), "title", room_title)

        clear_cache()
        ButtonFunction._refresh_ui({"live_broadcast_title_props": {"room_Titles_comboBox"}})
        return True

    @staticmethod
    def button_function_change_live_room_news(*args):
        """
        更改直播间公告
        """
        b_csrf_a = get_b_csrf_a()
        room_id = ButtonFunction._get_active_room_id()
        if not b_csrf_a or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法更改直播间公告")
            return False
        room_news_textbox_t = obs.obs_data_get_string(GlobalVariableOfData.script_settings,
                                                      widget.TextBox.roomNews.Name)
        try:
            res = b_csrf_a.change_room_news(room_id, room_news_textbox_t)
            turn_news_return = res.get("api_response")
            if not turn_news_return:
                log_save(obs.LOG_ERROR, f"直播间公告更改失败：{res.get('error') or res.get('message', '未知错误')}")
                return False
        except Exception as e:
            log_save(obs.LOG_ERROR, f"直播间公告更改失败{e}")
            return False
        if turn_news_return.get('code') == 0:
            log_save(obs.LOG_INFO, f"直播间公告更改成功: {room_news_textbox_t}")
        else:
            log_save(obs.LOG_WARNING, f"直播间公告更改失败{turn_news_return.get('message', '')}")
            return False

        widget.TextBox.roomNews.Text = room_news_textbox_t
        clear_cache()
        return True

    @staticmethod
    def button_function_true_live_room_common_area(*args):
        """将 组合框【常用分区】 中的值 映射到 组合框【一级分区】 和 组合框【二级分区】 """
        room_common_areas_combobox_value = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomCommonAreas.Name
        )
        log_save(obs.LOG_INFO, f"获取 组合框【常用分区】 当前选项的值: {room_common_areas_combobox_value}")
        if not room_common_areas_combobox_value or room_common_areas_combobox_value == "-1":
            log_save(obs.LOG_INFO, "无常用分区")
            return False
        try:
            parsed_area = json.loads(room_common_areas_combobox_value)
            room_common_parent_area_id, room_common_sub_area_id = next(iter(parsed_area.items()))
        except Exception as e:
            log_save(obs.LOG_ERROR, f"解析常用分区失败: {e}")
            return False
        log_save(obs.LOG_INFO, f"获取 常用分区 父分区id: {room_common_parent_area_id}, 子分区id: {room_common_sub_area_id}")

        obs.obs_data_set_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomParentArea.Name, str(room_common_parent_area_id)
        )
        if widget.ComboBox.roomParentArea.Obj is not None:
            obs.obs_property_modified(widget.ComboBox.roomParentArea.Obj, GlobalVariableOfData.script_settings)

        obs.obs_data_set_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomSubArea.Name, str(room_common_sub_area_id)
        )
        return True

    @staticmethod
    def button_function_start_parent_area(*args):
        """确认一级分区（优先复用缓存分区表，避免重复下载 150KB 分区数据）"""
        parent_live_area_combobox_value = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomParentArea.Name
        )
        if not parent_live_area_combobox_value or parent_live_area_combobox_value in ["-1"]:
            log_save(obs.LOG_WARNING, "请选择一级分区")
            return False

        area_obj_data_list = get_area_obj_data_list() or get_b_a_g().get_area_obj_list()
        sub_live_area_name4sub_live_area_id = {}
        for AreaObjData in (area_obj_data_list.get("data") or []) if isinstance(area_obj_data_list, dict) else []:
            if str(parent_live_area_combobox_value) == str(AreaObjData["id"]):
                for subAreaObj in AreaObjData.get("list", []):
                    sub_live_area_name4sub_live_area_id[str(subAreaObj["id"])] = subAreaObj["name"]
                break
        log_save(obs.LOG_INFO, f"子分区数据临时更新：共 {len(sub_live_area_name4sub_live_area_id)} 个子分区")

        if widget.ComboBox.roomSubArea.Obj is not None:
            obs.obs_property_list_clear(widget.ComboBox.roomSubArea.Obj)
            for sub_area_id, sub_area_name in sub_live_area_name4sub_live_area_id.items():
                if sub_area_id != widget.ComboBox.roomSubArea.Value:
                    obs.obs_property_list_add_string(widget.ComboBox.roomSubArea.Obj, sub_area_name, sub_area_id)
                else:
                    obs.obs_property_list_insert_string(
                        widget.ComboBox.roomSubArea.Obj,
                        0,
                        sub_area_name,
                        sub_area_id
                    )
            if obs.obs_property_list_item_count(widget.ComboBox.roomSubArea.Obj) > 0:
                first_sub_id = obs.obs_property_list_item_string(widget.ComboBox.roomSubArea.Obj, 0) or ""
                obs.obs_data_set_string(
                    GlobalVariableOfData.script_settings,
                    widget.ComboBox.roomSubArea.Name,
                    first_sub_id
                )
        return True

    @staticmethod
    def button_function_start_sub_area(*args):
        b_csrf_a = get_b_csrf_a()
        room_id = ButtonFunction._get_active_room_id()
        if not b_csrf_a or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法更改直播间分区")
            return False

        sub_live_area_combobox_value = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomSubArea.Name
        )
        if not sub_live_area_combobox_value or sub_live_area_combobox_value == "-1" or not str(sub_live_area_combobox_value).isdigit():
            log_save(obs.LOG_WARNING, "请选择有效的二级分区")
            return False

        change_room_area_return = b_csrf_a.change_room_area(room_id, int(sub_live_area_combobox_value))
        log_save(obs.LOG_INFO, f"更新直播间分区返回：{change_room_area_return}")
        if change_room_area_return.get("success"):
            log_save(obs.LOG_INFO, f"直播间分区更改成功: {sub_live_area_combobox_value}")
        else:
            if change_room_area_return.get("api_code") == 60024:
                ButtonFunction.button_function_face_auth()
            log_save(obs.LOG_WARNING, f"直播间分区更改失败：{change_room_area_return.get('message', '')}")
            return False

        clear_cache()
        ButtonFunction._refresh_ui(
            {"live_streaming_section_props": widget.props_Collection["live_streaming_section_props"]}
        )
        return True

    @staticmethod
    def button_function_jump_blive_web(*args):
        """
        跳转直播间后台网页
        """
        log_save(obs.LOG_INFO, f"即将跳转到网页{widget.Button.bliveWebJump.Url}")

    # ____________________-------------------____________________---------------------_______________________---------------
    @staticmethod
    def button_function_start_live(*args):
        """
        开始直播
        """
        b_csrf_a = get_b_csrf_a()
        room_id = ButtonFunction._get_active_room_id()
        if not b_csrf_a or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法开始直播")
            return False

        sub_live_area_combobox_value = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.roomSubArea.Name
        ) or widget.ComboBox.roomSubArea.Value
        if not sub_live_area_combobox_value or not str(sub_live_area_combobox_value).isdigit():
            log_save(obs.LOG_ERROR, f"无效的二级分区 ID: {sub_live_area_combobox_value}")
            return False

        live_streaming_platform = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.liveStreamingPlatform.Name
        ) or "pc_link"
        log_save(obs.LOG_INFO, f"使用【{live_streaming_platform}】平台 在【{sub_live_area_combobox_value}】分区 开播")

        start_live = b_csrf_a.start_live(room_id, int(sub_live_area_combobox_value), live_streaming_platform)
        log_save(obs.LOG_INFO, f"开播返回：{start_live}")
        if start_live.get("success"):
            log_save(obs.LOG_INFO, "开播成功。")
        else:
            if start_live.get("api_code") == 60024:
                ButtonFunction.button_function_face_auth()
            log_save(obs.LOG_ERROR, f"开播失败：【{start_live.get('message', '')}】。")
            return False

        platform_dict = widget.ComboBox.liveStreamingPlatform.Dictionary
        widget.ComboBox.liveStreamingPlatform.Text = next(
            (k for k, v in platform_dict.items() if v == live_streaming_platform),
            widget.ComboBox.liveStreamingPlatform.Text
        )
        widget.ComboBox.liveStreamingPlatform.Value = live_streaming_platform

        rtmp_info = (start_live.get("data") or {}).get("rtmp") or {}
        rtmp_server = rtmp_info.get("addr", "")
        rtmp_push_code = rtmp_info.get("code", "")
        log_save(obs.LOG_INFO, f"B站rtmp推流地址：{rtmp_server}")
        if rtmp_push_code:
            cb.copy(rtmp_push_code)
            log_save(obs.LOG_INFO, "已将rtmp推流码复制到剪贴板")

        streaming_service = obs.obs_frontend_get_streaming_service()
        if streaming_service is not None:
            streaming_service_settings = obs.obs_service_get_settings(streaming_service)
            try:
                currently_service_string = obs.obs_data_get_string(streaming_service_settings, "service")
                currently_rtmp_server = obs.obs_data_get_string(streaming_service_settings, "server")
                currently_rtmp_push_code = obs.obs_data_get_string(streaming_service_settings, "key")
                log_save(obs.LOG_INFO, f"目前obs的推流服务：【{currently_service_string}】，推流状态：{obs.obs_frontend_streaming_active()}")
                if widget.CheckBox.autoFillStreamServer.Bool:
                    if (
                        currently_rtmp_push_code == rtmp_push_code
                        and currently_rtmp_server == rtmp_server
                        and currently_service_string == "Bilibili Live - RTMP | 哔哩哔哩直播 - RTMP"
                    ):
                        log_save(obs.LOG_INFO, "推流信息未发生变化，准备推流")
                        if obs.obs_frontend_streaming_active():
                            log_save(obs.LOG_INFO, "正在推流状态中")
                        elif widget.CheckBox.linkStreamLiveStart.Bool:
                            log_save(obs.LOG_INFO, "即将开始推流")
                            GlobalVariableOfData.causeOfTheFrontDeskIncident = "开始直播并复制推流码"
                            obs.obs_frontend_streaming_start()
                        else:
                            log_save(obs.LOG_INFO, "联动推流开播已关闭")
                    else:
                        log_save(obs.LOG_INFO, "推流信息发生变化，更改推流信息")
                        streaming_active = False
                        if obs.obs_frontend_streaming_active():
                            streaming_active = True
                            log_save(obs.LOG_INFO, "正处于推流状态中，停止推流")
                            GlobalVariableOfData.causeOfTheFrontDeskIncident = "开始直播并复制推流码"
                            obs.obs_frontend_streaming_stop()
                        obs.obs_data_set_string(streaming_service_settings, "service",
                                                "Bilibili Live - RTMP | 哔哩哔哩直播 - RTMP")
                        obs.obs_data_set_string(streaming_service_settings, "server", rtmp_server)
                        obs.obs_data_set_string(streaming_service_settings, "key", rtmp_push_code)
                        obs.obs_service_update(streaming_service, streaming_service_settings)
                        if (streaming_active or widget.CheckBox.linkStreamLiveStart.Bool) and not obs.obs_frontend_streaming_active():
                            log_save(obs.LOG_INFO, "开始推流")
                            GlobalVariableOfData.causeOfTheFrontDeskIncident = "开始直播并复制推流码"
                            obs.obs_frontend_streaming_start()
                else:
                    log_save(obs.LOG_INFO, "自动填写直播服务器已关闭")
            finally:
                obs.obs_data_release(streaming_service_settings)
            obs.obs_frontend_save_streaming_service()

        clear_cache()
        ButtonFunction._refresh_ui({
            "props": {widget.Group.account.Name},
            "room_props": {widget.TextBox.roomStatus.Name},
            "live_props": widget.props_Collection["live_props"]
        })
        return True

    @staticmethod
    def button_function_rtmp_address_copy(*args):
        """
        复制直播服务器
        """
        b_s_a_m = get_b_s_a_m()
        room_id = ButtonFunction._get_active_room_id()
        if not b_s_a_m or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法获取直播服务器")
            return False
        stream_addr = b_s_a_m.get_live_stream_info(room_id)
        if stream_addr.get("success"):
            addr = ((stream_addr.get('data') or {}).get('rtmp') or {}).get('addr', '')
            if addr:
                cb.copy(addr)
                log_save(obs.LOG_INFO, f"已将 直播服务器【{addr}】 复制到剪贴板")
                return True
            log_save(obs.LOG_ERROR, "获取直播服务器失败：返回地址为空")
            return False
        log_save(obs.LOG_ERROR, f"获取直播服务器失败：{stream_addr.get('error') or stream_addr.get('message', '')}")
        return False

    @staticmethod
    def button_function_rtmp_stream_code_copy(*args):
        """
        复制直播推流码
        """
        b_s_a_m = get_b_s_a_m()
        room_id = ButtonFunction._get_active_room_id()
        if not b_s_a_m or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法获取直播推流码")
            return False
        stream_addr = b_s_a_m.get_live_stream_info(room_id)
        if stream_addr.get("success"):
            code = ((stream_addr.get('data') or {}).get('rtmp') or {}).get('code', '')
            if code:
                cb.copy(code)
                log_save(obs.LOG_INFO, "已将 直播推流码 复制到剪贴板")
                return True
            log_save(obs.LOG_ERROR, "获取直播推流码失败：返回推流码为空")
            return False
        log_save(obs.LOG_ERROR, f"获取直播推流码失败：{stream_addr.get('error') or stream_addr.get('message', '')}")
        return False

    @staticmethod
    def button_function_stop_live(*args):
        """
        结束直播
        """
        b_csrf_a = get_b_csrf_a()
        room_id = ButtonFunction._get_active_room_id()
        if not b_csrf_a or not room_id:
            log_save(obs.LOG_ERROR, "未登录或无直播间，无法结束直播")
            return False

        if widget.CheckBox.linkStreamLiveStop.Bool:
            if obs.obs_frontend_streaming_active():
                log_save(obs.LOG_INFO, "停止推流")
                GlobalVariableOfData.causeOfTheFrontDeskIncident = "结束直播"
                obs.obs_frontend_streaming_stop()
        else:
            log_save(obs.LOG_INFO, "联动推流停播已关闭")

        live_streaming_platform = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, 'live_streaming_platform_comboBox'
        ) or "pc_link"
        log_save(obs.LOG_INFO, f"在【{live_streaming_platform}】平台 结束直播")

        stop_live = b_csrf_a.stop_live(room_id, live_streaming_platform)
        log_save(obs.LOG_INFO, f"停播返回：{stop_live}")
        if stop_live.get("success"):
            log_save(obs.LOG_INFO, "停播成功。")
        else:
            log_save(obs.LOG_ERROR, f"停播失败：【{stop_live.get('message', '')}】。")
            return False

        clear_cache()
        ButtonFunction._refresh_ui({
            "props": {widget.Group.account.Name},
            "room_props": {widget.TextBox.roomStatus.Name},
            "live_props": widget.props_Collection["live_props"]
        })
        return True

    @staticmethod
    def button_function_true_live_appointment_day(*args):
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        """确认预约天"""
        appointment_day_int = obs.obs_data_get_int(GlobalVariableOfData.script_settings,
                                                   "live_bookings_day_digitalSlider")
        appointment_day_digital_slider_min = obs.obs_property_int_min(widget.DigitalDisplay.liveBookingsDay.Obj)
        appointment_day_digital_slider_max = obs.obs_property_int_max(widget.DigitalDisplay.liveBookingsDay.Obj)
        appointment_hour_int = obs.obs_data_get_int(GlobalVariableOfData.script_settings,
                                                    "live_bookings_hour_digitalSlider")
        appointment_hour_digital_slider_min = obs.obs_property_int_min(widget.DigitalDisplay.liveBookingsHour.Obj)
        appointment_hour_digital_slider_max = obs.obs_property_int_max(widget.DigitalDisplay.liveBookingsHour.Obj)
        appointment_minute_int = obs.obs_data_get_int(GlobalVariableOfData.script_settings,
                                                      "live_bookings_minute_digitalSlider")
        appointment_minute_digital_slider_min = obs.obs_property_int_min(widget.DigitalDisplay.liveBookingsMinute.Obj)
        appointment_minute_digital_slider_max = obs.obs_property_int_max(widget.DigitalDisplay.liveBookingsMinute.Obj)

        if appointment_day_int == 180 and (
                appointment_hour_digital_slider_min != 0 or appointment_hour_digital_slider_max != 0 or appointment_minute_digital_slider_min != 0 or appointment_minute_digital_slider_max != 0):
            log_save(obs.LOG_INFO, f"由于【预约天】等于180天了，所以将【预约时】和【预约分】锁定为：0")
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsHour.Obj, 0, 0, 0)
            if appointment_hour_int > 0:
                obs.obs_data_set_int(GlobalVariableOfData.script_settings, "live_bookings_hour_digitalSlider", 0)
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsMinute.Obj, 0, 0, 0)
            if appointment_minute_int > 0:
                obs.obs_data_set_int(GlobalVariableOfData.script_settings, "live_bookings_minute_digitalSlider", 0)
            return True

        if (((0 < appointment_day_int < 180) and appointment_hour_int <= 23) or (
                appointment_day_int == 0 and (0 < appointment_hour_int <= 23))) and (
                appointment_hour_digital_slider_min != 0 or appointment_hour_digital_slider_max != 23 or appointment_minute_digital_slider_min != 0 or appointment_minute_digital_slider_max != 59):
            log_save(obs.LOG_INFO,
                     f"由于【预约天】不为180天，且【预约天】和【预约时】其中一个不为0 所以将【预约分】最低值设定为：0")
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsHour.Obj, 0, 23, 1)
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsMinute.Obj, 0, 59, 1)
            return True

        if appointment_day_int == 0 and appointment_hour_int == 0 and (
                appointment_hour_digital_slider_min != 0 or appointment_hour_digital_slider_max != 23 or appointment_minute_digital_slider_min != 5 or appointment_minute_digital_slider_max != 59):
            log_save(obs.LOG_INFO, f"【预约天】和【预约时】其中均为0 所以将【预约分】最低值设定为：5")
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsHour.Obj, 0, 23, 1)
            obs.obs_property_int_set_limits(widget.DigitalDisplay.liveBookingsMinute.Obj, 5, 59, 1)
            if appointment_minute_int < 5:
                obs.obs_data_set_int(GlobalVariableOfData.script_settings, "live_bookings_minute_digitalSlider", 5)
            return True
        return False

    @staticmethod
    def button_function_true_live_appointment_hour(*args):
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        return ButtonFunction.button_function_true_live_appointment_day()

    @staticmethod
    def button_function_true_live_appointment_minute(*args):
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        return ButtonFunction.button_function_true_live_appointment_day()

    @staticmethod
    def button_function_creat_live_appointment(*args):
        """创建直播预约"""
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        # 获取直播预约天
        live_bookings_day = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.liveBookingsDay.Name
        )
        log_save(obs.LOG_INFO, f"直播预约天: {live_bookings_day}")
        # 获取直播预约时
        live_bookings_hour = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.liveBookingsHour.Name
        )
        log_save(obs.LOG_INFO, f"直播预约时: {live_bookings_hour}")
        # 获取直播预约分
        live_bookings_minute = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.liveBookingsMinute.Name
        )
        log_save(obs.LOG_INFO, f"直播预约分: {live_bookings_minute}")

        # 限制直播时间内范围
        if not (5 <= (live_bookings_day * 24 * 60 + live_bookings_hour * 60 + live_bookings_minute) <= 180 * 24 * 60):
            log_save(obs.LOG_ERROR, "直播预约时间需要大于 5 分钟且不超过 180 天")
            return False
        else:
            log_save(obs.LOG_INFO, f"直播预约时间: {live_bookings_day}天{live_bookings_hour}时{live_bookings_minute}分")

        b_csrf_a = get_b_csrf_a()
        if not b_csrf_a:
            log_save(obs.LOG_ERROR, "未登录账号，无法创建直播预约")
            return False

        # 获取直播预约标题
        live_bookings_title = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.TextBox.liveBookingsTitle.Name
        )
        log_save(obs.LOG_INFO, f"直播预约标题: {live_bookings_title}")
        # 获取是否发动态
        live_bookings_dynamic_is = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.liveBookingsDynamic.Name
        )
        log_save(obs.LOG_INFO, f"直播预约是否发动态: {live_bookings_dynamic_is}")

        # 创建直播预约
        create_reserve_return = b_csrf_a.create_reserve(
            title=live_bookings_title,
            live_plan_start_time=Tools.get_future_timestamp(
                live_bookings_day,
                live_bookings_hour,
                live_bookings_minute
            ),
            create_dynamic=live_bookings_dynamic_is
        )
        log_save(obs.LOG_INFO, f"创建直播预约返回: {create_reserve_return}")
        if create_reserve_return.get('success'):
            log_save(obs.LOG_INFO, "创建直播预约成功")
        else:
            log_save(obs.LOG_ERROR, f"创建直播预约失败: {create_reserve_return.get('error') or create_reserve_return.get('message', '')}")
            if create_reserve_return.get('api_code') == -400:
                log_save(obs.LOG_ERROR, f"直播预约标题错误: 【{live_bookings_title}】")
            return False

        clear_cache()
        ButtonFunction._refresh_ui({
            "booking_props": {"live_bookings_comboBox"},
            "booking_send_props": widget.props_Collection["booking_send_props"],
        })
        return True

    @staticmethod
    def button_function_cancel_live_appointment(*args):
        """取消直播预约"""
        b_csrf_a = get_b_csrf_a()
        if not b_csrf_a:
            log_save(obs.LOG_ERROR, "未登录账号，无法取消直播预约")
            return False
        live_bookings_sid = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.liveBookings.Name
        )
        log_save(obs.LOG_INFO, f"当前直播预约的sid: {live_bookings_sid}")
        if not live_bookings_sid or live_bookings_sid in ["-1"] or not str(live_bookings_sid).isdigit():
            log_save(obs.LOG_ERROR, "无直播预约")
            return False
        cancel_reserve_return = b_csrf_a.cancel_reserve(int(live_bookings_sid))
        log_save(obs.LOG_INFO, f"取消直播预约返回: {cancel_reserve_return}")
        if cancel_reserve_return.get('success'):
            log_save(obs.LOG_INFO, "取消直播预约成功")
        else:
            log_save(obs.LOG_ERROR, f"取消直播预约失败: {cancel_reserve_return.get('error') or cancel_reserve_return.get('message', '')}")
            return False

        clear_cache()
        ButtonFunction._refresh_ui({"booking_props": {"live_bookings_comboBox"}})
        return True

    @staticmethod
    def button_function_setting_danmu_data(*args):
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        widget.DigitalDisplay.danmuNumCommentsClient.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuNumCommentsClient.Name
        )
        number_of_comments_client = str(widget.DigitalDisplay.danmuNumCommentsClient.Value)

        widget.DigitalDisplay.danmuIntervalNumCommentsClient.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuIntervalNumCommentsClient.Name
        )
        interval_number_of_comments_client = str(widget.DigitalDisplay.danmuIntervalNumCommentsClient.Value)

        widget.CheckBox.enterRoomDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.enterRoomDisplay.Name
        )
        is_enter_room_display = "1" if widget.CheckBox.enterRoomDisplay.Bool else "0"

        widget.CheckBox.medalDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.medalDisplay.Name
        )
        is_medal_display = "1" if widget.CheckBox.medalDisplay.Bool else "0"

        widget.CheckBox.medalOtherDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.medalOtherDisplay.Name
        )
        is_medal_other_display = "1" if widget.CheckBox.medalOtherDisplay.Bool else "0"

        widget.CheckBox.medalUnLightDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.medalUnLightDisplay.Name
        )
        is_medal_un_light_display = "1" if widget.CheckBox.medalUnLightDisplay.Bool else "0"

        widget.CheckBox.lineBreakDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.lineBreakDisplay.Name
        )
        is_line_break_display = "1" if widget.CheckBox.lineBreakDisplay.Bool else "0"

        widget.CheckBox.tagAdministratorDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.tagAdministratorDisplay.Name
        )
        is_tag_administrator = "1" if widget.CheckBox.tagAdministratorDisplay.Bool else "0"

        widget.CheckBox.timestampDisplay.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.timestampDisplay.Name
        )
        is_timestamp_display = "1" if widget.CheckBox.timestampDisplay.Bool else "0"

        widget.DigitalDisplay.danmuNumCacheEntries.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuNumCacheEntries.Name
        )
        number_of_cache_entries = str(widget.DigitalDisplay.danmuNumCacheEntries.Value)

        widget.DigitalDisplay.danmuCacheDuration.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuCacheDuration.Name
        )
        cache_duration = str(widget.DigitalDisplay.danmuCacheDuration.Value)

        widget.DigitalDisplay.danmuFacePictureSize.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuFacePictureSize.Name
        )
        face_picture_size = str(widget.DigitalDisplay.danmuFacePictureSize.Value)

        widget.DigitalDisplay.danmuFanMedalTextSize.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuFanMedalTextSize.Name
        )
        fan_medal_text_size = str(widget.DigitalDisplay.danmuFanMedalTextSize.Value)

        widget.DigitalDisplay.danmuMessageTextSize.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuMessageTextSize.Name
        )
        message_text_size = str(widget.DigitalDisplay.danmuMessageTextSize.Value)

        widget.DigitalDisplay.danmuTimeTextSize.Value = obs.obs_data_get_int(
            GlobalVariableOfData.script_settings, widget.DigitalDisplay.danmuTimeTextSize.Name
        )
        time_text_size = str(widget.DigitalDisplay.danmuTimeTextSize.Value)

        setting = "/".join([
            number_of_comments_client,
            interval_number_of_comments_client,
            is_enter_room_display,
            is_medal_display,
            is_medal_other_display,
            is_medal_un_light_display,
            is_line_break_display,
            is_tag_administrator,
            is_timestamp_display,
            number_of_cache_entries,
            cache_duration,
            face_picture_size,
            fan_medal_text_size,
            message_text_size,
            time_text_size
        ])
        get_c_d_m().add_data(get_b_u_c_m().get_default_user_id(), "danmuSetting", setting, 1)
        log_save(obs.LOG_INFO, f"弹幕默认值更改：{setting}")
        clear_cache()
        return False

    @staticmethod
    def button_function_apply_danmu_css(*args, _refresh: bool = True):
        danmu_web_css_t: str = obs.obs_data_get_string(GlobalVariableOfData.script_settings,
                                                       widget.TextBox.danmuWebCss.Name)
        widget.TextBox.danmuWebCss.Text = danmu_web_css_t
        get_c_d_m().add_data(
            get_b_u_c_m().get_default_user_id(),
            "danmuWebCss",
            danmu_web_css_t,
            1
        )
        clear_cache()
        if _refresh:
            ButtonFunction._refresh_ui({"danmu_props": {widget.TextBox.danmuWebCss.Name}})
        return False

    @staticmethod
    def button_function_confirm_danmu_wss_port(*args, _refresh: bool = True):
        server_prot: str = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings,
            widget.TextBox.danmuWssProt.Name
        ).strip()
        log_save(obs.LOG_INFO, f"弹幕服务端口：{server_prot}")
        if not server_prot or not server_prot.isdigit() or not (1 <= int(server_prot) <= 65535):
            log_save(obs.LOG_WARNING, "错误: 服务端口不合法（需为 1-65535 的数字）")
            return False
        widget.TextBox.danmuWssProt.Text = server_prot
        get_c_d_m().add_data(get_b_u_c_m().get_default_user_id(), "danmuWssProt", server_prot, 1)
        clear_cache()
        if _refresh:
            ButtonFunction._refresh_ui({"danmu_props": {widget.TextBox.danmuWssProt.Name}})
        return True

    @staticmethod
    def button_function_add_danmu_roomid(*args, _refresh: bool = True):
        room: str = obs.obs_data_get_string(GlobalVariableOfData.script_settings, widget.ComboBox.danmuRoom.Name).strip()
        if room in widget.ComboBox.danmuRoom.Dictionary:
            room = str(widget.ComboBox.danmuRoom.Dictionary[room])
        if not room or not room.isdigit():
            log_save(obs.LOG_WARNING, f"无效的直播间房间号: {room}")
            return False
        log_save(obs.LOG_INFO, f"添加直播间：{room}")
        room_base_info = get_b_a_g().get_room_base_info(int(room))
        log_save(obs.LOG_INFO, f"获取直播间基本信息: {room_base_info}")
        if room_base_info.get("success") and room_base_info.get("data"):
            real_room_id = str(room_base_info["data"]["room_id"])
            get_c_d_m().add_data(get_b_u_c_m().get_default_user_id(), "danmuRoomid", real_room_id, 99)
            widget.ComboBox.danmuRoom.Value = real_room_id
            log_save(obs.LOG_INFO, f"添加直播间：{real_room_id}成功")
        else:
            return False

        clear_cache()
        if _refresh:
            ButtonFunction._refresh_ui({
                "danmu_props": {
                    "danmu_room_comboBox",
                    "danmu_send_group",
                },
                "danmu_send_props": {
                    "danmu_emoticons_comboBox",
                    "merge_emoticons_button",
                    "danmu_send_text_textBox",
                    "danmu_send_button",
                },
            })
        return True

    @staticmethod
    def button_function_del_danmu_roomid(*args):
        room: str = obs.obs_data_get_string(GlobalVariableOfData.script_settings, widget.ComboBox.danmuRoom.Name).strip()
        if room in widget.ComboBox.danmuRoom.Dictionary:
            room = str(widget.ComboBox.danmuRoom.Dictionary[room])
        log_save(obs.LOG_INFO, f"删除直播间：{room}")
        log_save(obs.LOG_INFO,
                 str(get_c_d_m().remove_data(get_b_u_c_m().get_default_user_id(), "danmuRoomid", str(room))))

        clear_cache()
        ButtonFunction._refresh_ui({
            "danmu_props": {
                "danmu_room_comboBox",
                "danmu_send_group",
            },
            "danmu_send_props": {
                "danmu_emoticons_comboBox",
                "merge_emoticons_button",
                "danmu_send_text_textBox",
                "danmu_send_button",
            },
        })
        return True

    @staticmethod
    def button_function_start_danmu_forwarding_service(*args):
        if GlobalVariableOfData.danmu_run_status:
            log_save(obs.LOG_INFO, "无法开启弹幕服务，弹幕服务正在运行")
            return False

        danmu_room_val = str(widget.ComboBox.danmuRoom.Value or "").strip()
        if not danmu_room_val.isdigit():
            log_save(obs.LOG_ERROR, f"无法开启弹幕服务，无效的直播间ID: {danmu_room_val}")
            return False
        target_room_id = int(danmu_room_val)

        wss_port_str = str(widget.TextBox.danmuWssProt.Text or "8765").strip()
        if not wss_port_str.isdigit() or not (1 <= int(wss_port_str) <= 65535):
            log_save(obs.LOG_ERROR, f"无法开启弹幕服务，无效的端口: {wss_port_str}")
            return False
        wss_port = int(wss_port_str)

        b_l_d_m = get_b_l_d_m()
        user_headers = _build_user_headers()
        if not b_l_d_m or not user_headers:
            log_save(obs.LOG_ERROR, "无法开启弹幕服务，请先登录账号")
            return False

        coin_color_table = {
            0: {
                'color_name': '蓝色',
                'css_color': '#0000FF',
                'primary_color': 'rgba(0, 123, 255, 1)',
                'secondary_color': 'rgba(0, 86, 179, 1)'
            },
            30: {
                'color_name': '浅蓝色',
                'css_color': '#87CEEB',
                'primary_color': 'rgba(135, 206, 235, 1)',
                'secondary_color': 'rgba(102, 178, 214, 1)'
            },
            50: {
                'color_name': '绿色',
                'css_color': '#008000',
                'primary_color': 'rgba(76, 175, 80, 1)',
                'secondary_color': 'rgba(56, 142, 60, 1)'
            },
            100: {
                'color_name': '黄色',
                'css_color': '#FFFF00',
                'primary_color': 'rgba(255, 235, 59, 1)',
                'secondary_color': 'rgba(253, 216, 53, 1)'
            },
            500: {
                'color_name': '橘色',
                'css_color': '#FFA500',
                'primary_color': 'rgba(255, 152, 0, 1)',
                'secondary_color': 'rgba(245, 124, 0, 1)'
            },
            1000: {
                'color_name': '洋红色',
                'css_color': '#FF00FF',
                'primary_color': 'rgba(233, 30, 99, 1)',
                'secondary_color': 'rgba(194, 24, 91, 1)'
            },
            2000: {
                'color_name': '红色',
                'css_color': '#FF0000',
                'primary_color': 'rgba(244, 67, 54, 1)',
                'secondary_color': 'rgba(229, 57, 53, 1)'
            }
        }
        coin_thresholds = sorted(coin_color_table.keys())
        guard_title_map = {'1': '总督', '2': '提督', '3': '舰长'}
        red_pocket_icon_url = "https://s1.hdslb.com/bfs/live/2b3de8fa9eddebfab4d62b3a953a90da2a4ab81c.png@100w_100h.webp"

        # 启动弹幕服务
        async def show_danmu():
            GlobalVariableOfData._danmu_loop = asyncio.get_running_loop()
            data_dir = Path(GlobalVariableOfData.scriptsDataDirpath)
            cached_paths: Set[str] = set()
            cached_sizes: Dict[str, tuple] = {}
            own_big_expressions = get_common_danmu_own_big_expression()

            # 仅在启动时获取一次主播 UID 和舰长列表，避免每条弹幕重复发 HTTP 请求阻塞事件循环
            room_info_res = get_b_a_g().get_room_base_info(target_room_id)
            room_owner_uid = (room_info_res.get("data") or {}).get("uid") if room_info_res and room_info_res.get("success") else None

            def get_color_by_amount(amount):
                matching_threshold = 0
                for threshold in coin_thresholds:
                    if amount >= threshold:
                        matching_threshold = threshold
                    else:
                        break
                return coin_color_table[matching_threshold], matching_threshold

            def ensure_local_image(url: str, rel_path: str, need_size: bool = False):
                """下载并缓存本地图片，避免重复磁盘 IO 与未关闭的 Image 句柄泄漏"""
                if not url:
                    return None
                local_path = data_dir / rel_path.lstrip('./')
                if rel_path not in cached_paths:
                    if not local_path.exists():
                        local_path.parent.mkdir(parents=True, exist_ok=True)
                        result = Tools.url2pillow_image(url, user_headers, GlobalVariableOfData.sslVerification)
                        pillow_img = result.get("PilImg") if result else None
                        if pillow_img is not None:
                            try:
                                pillow_img.save(local_path)
                                cached_sizes[rel_path] = pillow_img.size
                                cached_paths.add(rel_path)
                            except Exception as e:
                                log_save(obs.LOG_WARNING, f"保存缓存图片失败 ({rel_path}): {e}")
                                return None
                        else:
                            log_save(obs.LOG_DEBUG, f"无法获取图片 ({url}): {result.get('Message', '') if result else ''}")
                            return None
                    else:
                        cached_paths.add(rel_path)
                if need_size:
                    if rel_path not in cached_sizes:
                        try:
                            with Image.open(local_path) as img:
                                cached_sizes[rel_path] = img.size
                        except Exception:
                            cached_sizes[rel_path] = (40, 40)
                    return cached_sizes[rel_path]
                return None

            def cache_face(face_url: str) -> tuple:
                if not face_url:
                    size = widget.DigitalDisplay.danmuFacePictureSize.Value
                    return 'https://static.hdslb.com/images/member/noface.gif', size, size
                filename = face_url.rsplit('/', 1)[-1].split('?')[0]
                rel_path = f'./img/face/{filename}'
                ensure_local_image(face_url, rel_path, need_size=False)
                size = widget.DigitalDisplay.danmuFacePictureSize.Value
                return rel_path, size, size

            def cache_fleet_badge(fleet_title: str, badge_url: str) -> str:
                if not fleet_title or not badge_url:
                    return ''
                rel_path = f'./img/fleet/{fleet_title}.png'
                ensure_local_image(badge_url, rel_path, need_size=False)
                return rel_path if rel_path in cached_paths else badge_url

            def reply_with_a_callback_after_verification(auth_response: bytes):
                log_save(obs.LOG_INFO, "认证成功，连接已建立")
                if len(auth_response) < 16:
                    return
                package_len = struct.unpack('>I', auth_response[0:4])[0]
                head_length = struct.unpack('>H', auth_response[4:6])[0]
                prot_ver = struct.unpack('>H', auth_response[6:8])[0]
                opt_code = struct.unpack('>I', auth_response[8:12])[0]
                sequence = struct.unpack('>I', auth_response[12:16])[0]
                content_str = auth_response[head_length:package_len].decode('utf-8', errors='ignore')
                log_save(obs.LOG_INFO,
                         f"包总长度: {package_len} 字节\t头部长度: {head_length} 字节\t协议版本: {prot_ver}\t操作码: {opt_code} (8 = 认证回复)\t序列号: {sequence}\t正文内容: {content_str}")

            def send_heartbeat():
                if not GlobalVariableOfData.danmu_running:
                    ws_server.stop_server()
                    cdm.stop()

            def when_danmu_start(num_r):
                log_save(obs.LOG_INFO, f"启动 {num_r} 个弹幕连接...")
                GlobalVariableOfData.danmu_run_status = 1

            def when_danmu_started():
                log_save(obs.LOG_INFO, "所有弹幕连接已启动，等待停止信号...")
                GlobalVariableOfData.danmu_run_status = 2

            def danmu_processing(content: dict):
                GlobalVariableOfData._danmu_log_lines.append(json.dumps(content, ensure_ascii=False))
                if len(GlobalVariableOfData._danmu_log_lines) > 50000:
                    del GlobalVariableOfData._danmu_log_lines[:10000]

                def handle_live():
                    roomid = content['roomid']
                    if 'live_time' in content:
                        live_time = content['live_time']
                        live_platform = content['live_platform']
                        asyncio.create_task(ws_server.send_danmu_message({
                            "type": "live_start",
                            "messageData": f'🔴直播开始：房间{roomid} 平台[{live_platform}]',
                            "roomid": roomid,
                            "live_time": live_time,
                            "live_platform": live_platform,
                            "timestamp": live_time
                        }))

                def handle_danmu_msg():
                    content_info = content['info']
                    user_obj = content_info[0][15]["user"]
                    user_name = user_obj['base']["name"]
                    user_face_picture, face_picture_x, face_picture_y = cache_face(user_obj["base"].get("face", ""))
                    user_id = user_obj["uid"]

                    identity_title = ''
                    privilege_level = '0'
                    fleet_title = ''
                    fleet_badge = ''
                    if user_id in guard_dict:
                        identity_title = "member"
                        privilege_level = guard_dict[user_id]
                        fleet_title = guard_title_map.get(str(privilege_level), '')
                        fleet_badge = f'https://blc.huixinghao.cn/static/img/icons/guard-level-{privilege_level}.png'
                    if room_owner_uid is not None and user_id == room_owner_uid:
                        identity_title = "owner"
                    elif content_info[2][2] and widget.CheckBox.tagAdministratorDisplay.Bool:
                        identity_title = "moderator"

                    fan_medal_name = ''
                    fan_medal_level = '0'
                    fan_medal_color_start = ''
                    fan_medal_color_end = ''
                    fan_medal_color_border = ''
                    fan_medal_color_text = ''
                    fan_medal_color_level = ''
                    medal = user_obj.get('medal')
                    if medal:
                        light_ok = widget.CheckBox.medalUnLightDisplay.Bool or medal.get("is_light", False)
                        owner_ok = widget.CheckBox.medalOtherDisplay.Bool or (
                            room_owner_uid is not None and medal.get("ruid") == room_owner_uid
                        )
                        if light_ok and owner_ok:
                            fan_medal_name = medal["name"]
                            fan_medal_level = medal["level"]
                            fan_medal_color_start = medal["v2_medal_color_start"]
                            fan_medal_color_end = medal["v2_medal_color_end"]
                            fan_medal_color_border = medal["v2_medal_color_border"]
                            fan_medal_color_text = medal["v2_medal_color_text"]
                            fan_medal_color_level = medal["v2_medal_color_level"]
                            if fleet_title and medal.get('guard_icon'):
                                fleet_badge = cache_fleet_badge(fleet_title, medal['guard_icon'])

                    message_data = []
                    danmu_extra = json.loads(content_info[0][15]['extra'])
                    reply_uname = danmu_extra.get('reply_uname')
                    if reply_uname:
                        message_data.append({
                            'type': 'text',
                            'color': danmu_extra.get('reply_uname_color', ''),
                            'text': f"@{reply_uname}  "
                        })

                    image_information = content_info[0][13]
                    if image_information != "{}" and isinstance(image_information, dict):
                        img_rel = f"./img/image_information/{image_information['emoticon_unique']}.png"
                        img_w, img_h = ensure_local_image(image_information.get("url", ""), img_rel, need_size=True) or (80, 80)
                        message_data.append({
                            'type': 'image',
                            'alt': danmu_extra.get('content', ''),
                            'width': f'{img_w}px',
                            'height': f'{img_h}px',
                            'src': img_rel
                        })
                    else:
                        damu_text = content_info[1]
                        emots_map = danmu_extra.get('emots') or {}
                        tokens = sorted(
                            set(own_big_expressions.keys()) | set(emots_map.keys()),
                            key=len,
                            reverse=True
                        )
                        if tokens:
                            pattern = '(' + '|'.join(re.escape(tok) for tok in tokens) + ')'
                            segments = re.split(pattern, damu_text)
                        else:
                            segments = [damu_text]

                        for seg in segments:
                            if not seg:
                                continue
                            if seg in emots_map:
                                emot_info = emots_map[seg]
                                file_path = f"./img/emoji/{emot_info['emoticon_unique']}.png"
                                ensure_local_image(emot_info.get('url', ''), file_path, need_size=False)
                                message_data.append({
                                    'type': 'emoji',
                                    'alt': seg,
                                    'src': file_path
                                })
                            elif seg in own_big_expressions:
                                own_path = Path(own_big_expressions[seg])
                                img_path_in_web = f"./img/own/{own_path.name}"
                                if img_path_in_web not in cached_sizes:
                                    try:
                                        with Image.open(own_path) as img_c:
                                            cached_sizes[img_path_in_web] = img_c.size
                                    except Exception:
                                        cached_sizes[img_path_in_web] = (80, 80)
                                width, height = cached_sizes[img_path_in_web]
                                message_data.append({
                                    'type': 'image',
                                    'alt': seg,
                                    'height': f'{height}px',
                                    'width': f'{width}px',
                                    'src': img_path_in_web
                                })
                            else:
                                message_data.append({
                                    'type': 'text',
                                    'text': seg
                                })

                    timestamp = content_info[9]['ts']
                    is_admin = content_info[2][2]
                    is_fan_group = bool(fan_medal_name and widget.CheckBox.medalDisplay.Bool)

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "danmu",
                        "uName": user_name,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "uId": user_id,
                        "identityTitle": identity_title,
                        "privilegeLevel": privilege_level,
                        "fleetTitle": fleet_title,
                        "fanMedalName": fan_medal_name,
                        "fanMedalLevel": fan_medal_level,
                        "fanMedalColorStart": fan_medal_color_start,
                        "fanMedalColorEnd": fan_medal_color_end,
                        "fanMedalColorBorder": fan_medal_color_border,
                        "fanMedalColorText": fan_medal_color_text,
                        "fanMedalColorLevel": fan_medal_color_level,
                        "fanMedalTextSize": widget.DigitalDisplay.danmuFanMedalTextSize.Value,
                        "fleetBadge": fleet_badge,
                        "messageData": message_data,
                        "messageTextSize": widget.DigitalDisplay.danmuMessageTextSize.Value,
                        "timestamp": timestamp,
                        "timeTextSize": widget.DigitalDisplay.danmuTimeTextSize.Value,
                        "isAdmin": is_admin,
                        "isFanGroup": is_fan_group,
                        "lineBreakDisplay": widget.CheckBox.lineBreakDisplay.Bool,
                        "isTimestampDisplay": widget.CheckBox.timestampDisplay.Bool,
                        "user": user_name,
                        "medal": f'【{fan_medal_name}|{fan_medal_level}】' if fan_medal_name else None,
                        "wealth": f'[{content_info[16][0]}]' if content_info[16][0] else None,
                        "content": content_info[1],
                        "reply_to": f"@{reply_uname}" if reply_uname else None,
                    }))

                def handle_super_chat(msg_type: str):
                    contentdata = content['data']
                    u_name = contentdata['user_info']['uname']
                    u_id = contentdata['uid']
                    face_url = (contentdata.get("uinfo") or {}).get("base", {}).get("face") or contentdata['user_info'].get('face', '')
                    user_face_picture, face_picture_x, face_picture_y = cache_face(face_url)
                    timestamp = content["send_time"]
                    price = contentdata["price"]
                    _, price_level = get_color_by_amount(int(price))
                    medal_info = contentdata.get('medal_info') or {}
                    mfo = f"【{medal_info['medal_name']}|{medal_info['medal_level']}】" if medal_info.get('medal_name') else ""

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": msg_type,
                        "uName": u_name,
                        "uId": u_id,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "timestamp": timestamp,
                        "price": price,
                        "priceLevel": price_level,
                        "messagePrimaryColor": contentdata['background_color_start'],
                        "messageSecondaryColor": contentdata['background_bottom_color'],
                        "messageData": contentdata['message'],
                        "showOnlyHeader": False,
                        "user": u_name,
                        "uid": u_id,
                        "medal": mfo,
                        "message": contentdata['message'],
                        "duration": contentdata['time'],
                    }))

                def handle_send_gift():
                    contentdata = content['data']
                    u_name = contentdata['uname']
                    u_id = contentdata['uid']
                    face_url = (contentdata.get("sender_uinfo") or {}).get("base", {}).get("face") or contentdata.get("face", "")
                    user_face_picture, face_picture_x, face_picture_y = cache_face(face_url)
                    timestamp = contentdata["timestamp"]
                    price = contentdata['total_coin'] / 1000
                    message_bg_color, price_level = get_color_by_amount(int(price))

                    batch_combo = contentdata.get('batch_combo_send')
                    if batch_combo:
                        action = batch_combo['action']
                        blind = batch_combo.get('blind_gift')
                        if blind:
                            actual_amount = blind['gift_tip_price'] * contentdata['num'] / 1000
                            consumption_amount = contentdata['total_coin'] / 1000
                            profit_and_loss = f"\t({round(actual_amount - consumption_amount, 3)}￥)"
                            message_data = f"{action}\t【{blind['original_gift_name']}】{blind['gift_action']}《{batch_combo['gift_name']}》X {contentdata['num']}个\t{profit_and_loss}"
                            coin = f"{actual_amount}￥\t{(blind['gift_tip_price'] * contentdata['num'] - contentdata['total_coin']) / 1000}￥"
                            tfo = f"{action}\t【{blind['original_gift_name']}】{blind['gift_action']}{contentdata['num']}个《{batch_combo['gift_name']}》\t{coin}"
                        else:
                            message_data = f"{action}《{batch_combo['gift_name']}》X {contentdata['num']}个"
                            coin = f"{contentdata['total_coin'] * contentdata['num'] / 1000}￥"
                            tfo = f"{action}{contentdata['num']}个《{batch_combo['gift_name']}》\t{coin}"
                    else:
                        message_data = f"{contentdata['action']}《{contentdata['giftName']}》X {contentdata['num']}个"
                        tfo = f"{contentdata['action']}{contentdata['num']}个《{contentdata['giftName']}》"

                    medal_info = contentdata.get('medal_info') or {}
                    mfo = f"【{medal_info['medal_name']}|{medal_info['medal_level']}】" if medal_info.get('medal_name') else ""
                    wfo = f"[{contentdata['wealth_level']}]" if contentdata.get('wealth_level') else ''

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "gift",
                        "uName": u_name,
                        "uId": u_id,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "timestamp": timestamp,
                        "price": price,
                        "priceLevel": price_level,
                        "messagePrimaryColor": message_bg_color["primary_color"],
                        "messageSecondaryColor": message_bg_color["secondary_color"],
                        "messageData": message_data,
                        "showOnlyHeader": False,
                        "user": u_name,
                        "medal": mfo,
                        "wealth": wfo,
                        "gift_name": contentdata.get('giftName', ''),
                        "gift_count": contentdata['num'],
                        "total_coin": contentdata['total_coin'],
                        "message": tfo
                    }))

                def handle_user_toast_v2():
                    contentdata = content['data']
                    u_name = contentdata["sender_uinfo"]["base"]["name"]
                    u_id = contentdata["sender_uinfo"]["uid"]
                    face_url = contentdata["sender_uinfo"]["base"].get("face", "")
                    if not face_url:
                        card_res = get_b_a_g().get_bilibili_user_card(u_id, True)
                        face_url = (((card_res.get("data") or {}).get("data") or {}).get("card") or {}).get("face", "") if card_res else ""
                    user_face_picture, face_picture_x, face_picture_y = cache_face(face_url)
                    timestamp = content["send_time"]
                    message_data = contentdata["toast_msg"]
                    privilege_level = contentdata["guard_info"]["guard_level"]
                    guard_dict[u_id] = privilege_level
                    fleet_title = guard_title_map.get(str(privilege_level), '')
                    badge_url = f'https://blc.huixinghao.cn/static/img/icons/guard-level-{privilege_level}.png' if widget.CheckBox.medalOtherDisplay.Bool else ''
                    fleet_badge = cache_fleet_badge(fleet_title, badge_url) if badge_url else ''
                    membership_header_color = contentdata["option"]["color"]
                    price = contentdata['pay_info']['price'] / 1000
                    unit = contentdata['pay_info']['unit']
                    guard_name = guard_title_map.get(str(privilege_level), f"未知({privilege_level})")

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "user_toast_v2",
                        "uName": u_name,
                        "uId": u_id,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "timestamp": timestamp,
                        "messageData": message_data,
                        "fleetBadge": fleet_badge,
                        "membershipHeaderColor": membership_header_color,
                        "identityTitle": "member",
                        "privilegeLevel": privilege_level,
                        "fleetTitle": fleet_title,
                        "user": u_name,
                        "uid": u_id,
                        "guard_level": privilege_level,
                        "guard_name": guard_name,
                        "price": price,
                        "unit": unit,
                        "message": f"{u_name}开通{guard_name} {price}元/{unit}",
                    }))

                def handle_red_pocket_new():
                    contentdata = content['data']
                    u_name = contentdata['uname']
                    u_id = contentdata['uid']
                    face_url = (contentdata.get("sender_info") or {}).get("base", {}).get("face", "")
                    user_face_picture, face_picture_x, face_picture_y = cache_face(face_url)
                    timestamp = contentdata['start_time']
                    price = contentdata['price'] / 10
                    message_bg_color, price_level = get_color_by_amount(int(price))
                    medal_info = contentdata.get('medal_info') or {}
                    mfo = f"【{medal_info['medal_name']}|{medal_info['medal_level']}】" if medal_info.get('medal_name') else ""
                    wfo = f"[{contentdata['wealth_level']}]" if contentdata.get('wealth_level') else ''

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "red_pocket_v2",
                        "uName": u_name,
                        "uId": u_id,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "timestamp": timestamp,
                        "price": price,
                        "priceLevel": price_level,
                        "messagePrimaryColor": message_bg_color["primary_color"],
                        "messageSecondaryColor": message_bg_color["secondary_color"],
                        "messageData": f"{u_name}{contentdata['action']}{contentdata['gift_name']}",
                        "showOnlyHeader": False,
                        "user": u_name,
                        "medal": mfo,
                        "wealth": wfo,
                        "action": contentdata['action'],
                    }))

                def handle_red_pocket_start():
                    contentdata = content['data']
                    user_face_picture, face_picture_x, face_picture_y = cache_face(red_pocket_icon_url)
                    price = contentdata['total_price'] / 1000
                    message_bg_color, price_level = get_color_by_amount(int(price))
                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "red_pocket_v2_start",
                        "uName": contentdata['sender_name'],
                        "uId": "",
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "timestamp": contentdata['start_time'],
                        "price": price,
                        "priceLevel": price_level,
                        "messagePrimaryColor": message_bg_color["primary_color"],
                        "messageSecondaryColor": message_bg_color["secondary_color"],
                        "messageData": f"{contentdata['danmu']}",
                        "showOnlyHeader": False,
                        "countdownDuration": contentdata['last_time'] * 1000
                    }))

                def handle_red_pocket_winners():
                    contentdata = content['data']
                    user_face_picture, face_picture_x, face_picture_y = cache_face(red_pocket_icon_url)

                    award_users = {}
                    winner_list = []
                    awards_map = contentdata.get("awards") or {}
                    for winner in contentdata.get("winner_info") or []:
                        winner_mid, winner_uname, _, award_id = winner[0], winner[1], winner[2], winner[3]
                        award_users.setdefault(award_id, []).append(winner_uname)
                        gift_info = awards_map.get(str(award_id), {})
                        gift_name = gift_info.get('award_name', '未知礼物')
                        gift_price = gift_info.get('award_price', 0)
                        winner_list.append(f"{winner_uname}({winner_mid})获得[{gift_name}]({gift_price / 1000}￥)")

                    award_order = sorted(
                        list(award_users.keys()),
                        key=lambda x: (-len(award_users.get(x, [])), -awards_map.get(str(x), {}).get("award_price", 0))
                    )
                    missing_awards = set(int(aid) for aid in awards_map.keys()) - set(award_order)
                    award_order.extend(missing_awards)

                    message_data = []
                    for award_id in award_order:
                        award_info = awards_map.get(str(award_id))
                        if not award_info:
                            continue
                        message_data.append({
                            'type': 'image',
                            'alt': award_info["award_name"],
                            'width': '40px',
                            'height': '40px',
                            'src': award_info["award_pic"]
                        })
                        users = award_users.get(award_id, [])
                        message_data.append({
                            'type': 'text',
                            'text': "\\".join(users) if users else "【无】"
                        })

                    lot_id = contentdata['lot_id']
                    total_num = contentdata['total_num']
                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "red_pocket_winners",
                        "uName": "红包中奖",
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "uId": "",
                        "identityTitle": "",
                        "privilegeLevel": "0",
                        "fleetTitle": "",
                        "fanMedalName": "",
                        "fanMedalLevel": "0",
                        "fanMedalColorStart": "",
                        "fanMedalColorEnd": "",
                        "fanMedalColorBorder": "",
                        "fanMedalColorText": "",
                        "fanMedalColorLevel": "",
                        "fanMedalTextSize": widget.DigitalDisplay.danmuFanMedalTextSize.Value,
                        "fleetBadge": "",
                        "messageData": message_data,
                        "messageTextSize": widget.DigitalDisplay.danmuMessageTextSize.Value,
                        "timestamp": time.time(),
                        "timeTextSize": widget.DigitalDisplay.danmuTimeTextSize.Value,
                        "isAdmin": True,
                        "isFanGroup": False,
                        "lineBreakDisplay": widget.CheckBox.lineBreakDisplay.Bool,
                        "isTimestampDisplay": widget.CheckBox.timestampDisplay.Bool,
                        "lot_id": lot_id,
                        "total_num": total_num,
                        "winners": winner_list,
                        "message": f"红包{lot_id} 共{total_num}个礼物 {'、'.join(winner_list)}",
                    }))

                def handle_interact_word_v2():
                    if not widget.CheckBox.enterRoomDisplay.Bool:
                        return
                    contentdata = content['data']
                    uinfo = contentdata["uinfo"]
                    user_name = contentdata['uname']
                    user_face_picture, face_picture_x, face_picture_y = cache_face(uinfo["base"].get("face", ""))
                    user_id = uinfo["uid"]

                    identity_title = ''
                    privilege_level = '0'
                    fleet_title = ''
                    fleet_badge = ''
                    if user_id in guard_dict:
                        identity_title = "member"
                        privilege_level = guard_dict[user_id]
                        fleet_title = guard_title_map.get(str(privilege_level), '')
                    if room_owner_uid is not None and user_id == room_owner_uid:
                        identity_title = "owner"

                    fan_medal_name = ''
                    fan_medal_level = '0'
                    fan_medal_color_start = ''
                    fan_medal_color_end = ''
                    fan_medal_color_border = ''
                    fan_medal_color_text = ''
                    fan_medal_color_level = ''
                    medal = uinfo.get("medal") or {}
                    if medal.get("level"):
                        light_ok = widget.CheckBox.medalUnLightDisplay.Bool or medal.get("is_light", False)
                        owner_ok = widget.CheckBox.medalOtherDisplay.Bool or (
                            room_owner_uid is not None and medal.get("ruid") == room_owner_uid
                        )
                        if light_ok and owner_ok:
                            fan_medal_name = medal["name"]
                            fan_medal_level = medal["level"]
                            fan_medal_color_start = medal["v2_medal_color_start"]
                            fan_medal_color_end = medal["v2_medal_color_end"]
                            fan_medal_color_border = medal["v2_medal_color_border"]
                            fan_medal_color_text = medal["v2_medal_color_text"]
                            fan_medal_color_level = medal["v2_medal_color_level"]
                            if fleet_title and medal.get('guard_icon'):
                                fleet_badge = cache_fleet_badge(fleet_title, medal['guard_icon'])

                    msg_type_map = {
                        1: "🏠进入直播间",
                        2: "⭐关注直播间",
                        3: "💫分享直播间",
                    }
                    interact_text = msg_type_map.get(
                        contentdata['msg_type'],
                        f"{contentdata['msg_type']}❓进入直播间或关注消息或分享直播间"
                    )
                    message_data = [{
                        'type': 'text',
                        'color': uinfo["base"]["name_color_str"],
                        'shadow': "rgb(0 0 0) 0px 0px 5px, rgb(255 0 0) 0px 0px 10px, rgb(51, 204, 255) 0px 0px 15px, rgb(255 196 0) 0px 0px 20px, rgb(72 255 0) 0px 0px 25px",
                        'text': interact_text
                    }]

                    asyncio.create_task(ws_server.send_danmu_message({
                        "type": "interact",
                        "uName": user_name,
                        "facePicture": user_face_picture,
                        "facePictureX": face_picture_x,
                        "facePictureY": face_picture_y,
                        "uId": user_id,
                        "identityTitle": identity_title,
                        "privilegeLevel": privilege_level,
                        "fleetTitle": fleet_title,
                        "fanMedalName": fan_medal_name,
                        "fanMedalLevel": fan_medal_level,
                        "fanMedalColorStart": fan_medal_color_start,
                        "fanMedalColorEnd": fan_medal_color_end,
                        "fanMedalColorBorder": fan_medal_color_border,
                        "fanMedalColorText": fan_medal_color_text,
                        "fanMedalColorLevel": fan_medal_color_level,
                        "fanMedalTextSize": widget.DigitalDisplay.danmuFanMedalTextSize.Value,
                        "fleetBadge": fleet_badge,
                        "messageData": message_data,
                        "messageTextSize": widget.DigitalDisplay.danmuMessageTextSize.Value,
                        "timestamp": contentdata["timestamp"],
                        "timeTextSize": widget.DigitalDisplay.danmuTimeTextSize.Value,
                        "isAdmin": False,
                        "isFanGroup": bool(fan_medal_name and widget.CheckBox.medalDisplay.Bool),
                        "lineBreakDisplay": widget.CheckBox.lineBreakDisplay.Bool,
                        "isTimestampDisplay": widget.CheckBox.timestampDisplay.Bool,
                    }))

                cmd_handlers = {
                    "LIVE": handle_live,
                    "DANMU_MSG": handle_danmu_msg,
                    "SUPER_CHAT_MESSAGE": lambda: handle_super_chat("super_chat"),
                    "SUPER_CHAT_MESSAGE_JPN": lambda: handle_super_chat("super_chat_jpn"),
                    "SEND_GIFT": handle_send_gift,
                    "USER_TOAST_MSG_V2": handle_user_toast_v2,
                    "POPULARITY_RED_POCKET_V2_NEW": handle_red_pocket_new,
                    "POPULARITY_RED_POCKET_V2_START": handle_red_pocket_start,
                    "POPULARITY_RED_POCKET_V2_WINNER_LIST": handle_red_pocket_winners,
                    "INTERACT_WORD_V2": handle_interact_word_v2,
                }
                handler = cmd_handlers.get(content.get('cmd'))
                if handler is not None:
                    try:
                        handler()
                    except Exception as e:
                        log_save(obs.LOG_WARNING, f"处理弹幕消息 {content.get('cmd')} 失败: {e}")

            guard_dict = {}
            if room_owner_uid is not None:
                guard_res = get_b_a_g().get_guard_list(
                    target_room_id,
                    room_owner_uid,
                    page=1,
                    page_size=20,
                    typ=5,
                    include_total_list=True
                )
                if guard_res and guard_res.get("success"):
                    for guard in (guard_res.get("data") or {}).get("total_list", []):
                        guard_dict[guard["uinfo"]["uid"]] = guard["uinfo"]["guard"]["level"]

            ws_server = WebSocketServer(port=wss_port)
            ws_server.registerCallback = lambda clients_count: log_save(obs.LOG_INFO, f"新的网页客户端连接，当前连接数: {clients_count}")
            ws_server.unregisterCallback = lambda clients_count: log_save(obs.LOG_INFO, f"网页客户端断开，当前连接数: {clients_count}")
            ws_server.startServerCallback = lambda host, port: log_save(obs.LOG_INFO, f"弹幕转发服务器启动在 ws://{host}:{port}")
            ws_server.serverCancelledCallback = lambda: log_save(obs.LOG_INFO, "WebSocket 服务器被取消")
            ws_server.serverErroCallback = lambda ero: log_save(obs.LOG_INFO, f"WebSocket 服务器错误: {ero}")
            ws_server.serverStopCallback = lambda: log_save(obs.LOG_INFO, "WebSocket 服务器已停止")

            cdm = b_l_d_m.connect_room(
                target_room_id,
                widget.DigitalDisplay.danmuNumCommentsClient.Value,
                widget.DigitalDisplay.danmuIntervalNumCommentsClient.Value / 1000
            )
            cdm.o_m_d.max_size = widget.DigitalDisplay.danmuNumCacheEntries.Value
            cdm.o_m_d.ttl_seconds = widget.DigitalDisplay.danmuCacheDuration.Value
            cdm.replyAuthenticationPackageCallable = lambda content: log_save(obs.LOG_INFO, f"身份验证回复: {content}\n")
            cdm.ordinaryBagCallable = danmu_processing
            cdm.sendAuthenticationPackageReplyCallable = reply_with_a_callback_after_verification
            cdm.connectionFailureCallback = lambda delay, retry_count: log_save(obs.LOG_INFO, f"连接失败，{delay}秒后重试... (重试次数: {retry_count})")
            cdm.authenticationResponseTimeoutCallback = lambda: log_save(obs.LOG_INFO, "认证响应超时")
            cdm.authenticationFailureCallback = lambda e: log_save(obs.LOG_INFO, f"认证失败: {e}")
            cdm.heartRateCallback = send_heartbeat
            cdm.heartRateFailureCallback = lambda e: log_save(obs.LOG_INFO, f"心跳发送失败: {e}")
            cdm.multipleMessagesCallback = when_danmu_start
            cdm.multipleMessagesSuccessCallback = when_danmu_started
            cdm.messagesStopCallback = lambda: log_save(obs.LOG_INFO, "收到停止信号，正在关闭连接...")
            cdm.interruptStartupCallback = lambda: log_save(obs.LOG_INFO, "收到中断信号")
            cdm.abnormalStartupCallback = lambda e: log_save(obs.LOG_INFO, f"启动异常: {e}")
            cdm.stopConnectionCallback = lambda: log_save(obs.LOG_INFO, "正在停止弹幕连接...")
            cdm.connectionStoppedCallback = lambda: log_save(obs.LOG_INFO, "弹幕连接已停止")

            GlobalVariableOfData.ws_server = ws_server
            GlobalVariableOfData.cdm = cdm

            server_task = asyncio.create_task(ws_server.run_forever())
            await asyncio.sleep(0.5)  # 等待服务器绑定端口
            log_save(obs.LOG_INFO, "WebSocket 服务器启动完成")
            try:
                danmu_task = asyncio.create_task(cdm.start_async())
                log_save(obs.LOG_INFO, "弹幕系统启动完成，等待消息...")
                await asyncio.gather(server_task, danmu_task, return_exceptions=True)
            except KeyboardInterrupt:
                log_save(obs.LOG_INFO, "收到中断信号，正在关闭...")
            except Exception as e:
                log_save(obs.LOG_INFO, f"程序异常: {e}")
            finally:
                await ws_server.stop_server_async()
                await cdm.stop_async()
                GlobalVariableOfData.danmu_run_status = False
                GlobalVariableOfData.danmu_running = False
                GlobalVariableOfData.ws_server = None
                GlobalVariableOfData.cdm = None
                GlobalVariableOfData._danmu_loop = None
                # 统一在此保存一次弹幕日志，避免多线程/多连接心跳竞态重复写文件
                try:
                    danmu_log_content = GlobalVariableOfData.get_danmu_log_recording()
                    if danmu_log_content and GlobalVariableOfData.danmuLogDir:
                        log_dir = Path(GlobalVariableOfData.danmuLogDir)
                        log_dir.mkdir(parents=True, exist_ok=True)
                        new_log_path = log_dir / f"{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
                        with open(new_log_path, "w", encoding="utf-8") as f:
                            f.write(danmu_log_content)
                except Exception as log_err:
                    log_save(obs.LOG_WARNING, f"保存弹幕日志失败: {log_err}")

        log_save(obs.LOG_INFO, "开启弹幕服务")
        GlobalVariableOfData.danmu_running = True
        GlobalVariableOfData.danmu_run_status = 1

        def start():
            GlobalVariableOfData._danmu_log_lines = []
            GlobalVariableOfData.danmuLog = ''
            try:
                asyncio.run(show_danmu())
            except Exception as e:
                log_save(obs.LOG_ERROR, f"弹幕服务线程异常退出: {e}")
                GlobalVariableOfData.danmu_run_status = False
                GlobalVariableOfData.danmu_running = False
                GlobalVariableOfData.ws_server = None
                GlobalVariableOfData.cdm = None
                GlobalVariableOfData._danmu_loop = None

        show_danmu_thread = threading.Thread(target=start, daemon=True)
        GlobalVariableOfData.server_thread = show_danmu_thread
        show_danmu_thread.start()

        ButtonFunction._refresh_ui({
            "danmu_props": {
                widget.DigitalDisplay.danmuNumCommentsClient.Name,
                widget.DigitalDisplay.danmuIntervalNumCommentsClient.Name,
                widget.TextBox.danmuWssProt.Name,
                widget.ComboBox.danmuRoom.Name,
                widget.TextBox.danmuWebCss.Name,
                widget.Group.danmuSend.Name,
            },
            "danmu_send_props": widget.props_Collection["danmu_send_props"],
        })
        return True

    @staticmethod
    def button_function_add_danmu_browser(*args):
        if len(args) == 2:
            props = args[0]
            prop = args[1]
        if len(args) == 3:
            settings = args[2]
        # -----------------------------------------------------------------------------------------------------------
        # 添加网页源-------------------------------------------------------------------------------------------------
        ButtonFunction.button_function_remove_danmu_browser()  # 先删除原有的弹幕浏览器源
        html_content = r"""
        <!DOCTYPE html>
        <html lang="zh" nighteye="disabled">
            <head>
                <meta charset="UTF-8">
                <title>blivechat</title>
                <style>
                    @charset "UTF-8";
                    .el-tooltip:focus:hover,.el-tooltip:focus:not(.focusing) {
                        outline-width:0
                    }
                    .el-badge__content,.el-progress.is-exception .el-progress-bar__inner {
                        background-color:#f56c6c
                    }
                    .el-badge {
                        position:relative;
                        vertical-align:middle;
                        display:inline-block
                    }
                    .el-badge__content {
                        border-radius:10px;
                        color:#fff;
                        display:inline-block;
                        font-size:12px;
                        height:18px;
                        line-height:18px;
                        padding:0 6px;
                        text-align:center;
                        white-space:nowrap;
                        border:1px solid #fff
                    }
                    .el-badge__content.is-fixed {
                        position:absolute;
                        top:0;
                        right:10px;
                        -webkit-transform:translateY(-50%) translateX(100%);
                        transform:translateY(-50%) translateX(100%)
                    }
                    .el-badge__content.is-fixed.is-dot {
                        right:5px
                    }
                    .el-badge__content.is-dot {
                        height:8px;
                        width:8px;
                        padding:0;
                        right:0;
                        border-radius:50%
                    }
                    .el-badge__content--primary {
                        background-color:#409eff
                    }
                    .el-badge__content--success {
                        background-color:#67c23a
                    }
                    .el-badge__content--warning {
                        background-color:#e6a23c
                    }
                    .el-badge__content--info {
                        background-color:#909399
                    }
                    .el-badge__content--danger {
                        background-color:#f56c6c
                    }
                    .el-divider__text,.el-image__error,.el-link,.el-timeline,.el-transfer__button i,.el-transfer__button span {
                        font-size:14px
                    }
                    .el-image__error,.el-timeline-item__dot {
                        display:-webkit-box;
                        display:-ms-flexbox
                    }
                    .el-image__error,.el-image__placeholder {
                        background:#f5f7fa
                    }
                    .el-image__error,.el-image__inner,.el-image__placeholder {
                        width:100%;
                        height:100%
                    }
                    .el-image {
                        position:relative;
                        display:inline-block;
                        overflow:hidden
                    }
                    .el-image__inner {
                        vertical-align:top
                    }
                    .el-image__inner--center {
                        position:relative;
                        top:50%;
                        left:50%;
                        -webkit-transform:translate(-50%,-50%);
                        transform:translate(-50%,-50%);
                        display:block
                    }
                    .el-image__error {
                        display:flex;
                        -webkit-box-pack:center;
                        -ms-flex-pack:center;
                        justify-content:center;
                        -webkit-box-align:center;
                        -ms-flex-align:center;
                        align-items:center;
                        color:#c0c4cc;
                        vertical-align:middle
                    }
                    html {
                        font-family:Helvetica Neue,Helvetica,PingFang SC,Hiragino Sans GB,Microsoft YaHei,"\5FAE \8F6F\96C5 \9ED1 ",微软雅黑,Arial,sans-serif
                    }
                    #app,body,html {
                        height:100%
                    }
                    body {
                        margin:0;
                        background-color:#f6f8fa
                    }
                    a,a:focus,a:hover {
                        text-decoration:none
                    }
                    canvas.yt-img-shadow,caption.yt-img-shadow,center.yt-img-shadow,cite.yt-img-shadow,code.yt-img-shadow,dd.yt-img-shadow,del.yt-img-shadow,dfn.yt-img-shadow,div.yt-img-shadow,dl.yt-img-shadow,dt.yt-img-shadow,em.yt-img-shadow,embed.yt-img-shadow,fieldset.yt-img-shadow,font.yt-img-shadow,form.yt-img-shadow,h1.yt-img-shadow,h2.yt-img-shadow,h3.yt-img-shadow,h4.yt-img-shadow,h5.yt-img-shadow,h6.yt-img-shadow,hr.yt-img-shadow,i.yt-img-shadow,iframe.yt-img-shadow,img.yt-img-shadow,ins.yt-img-shadow,kbd.yt-img-shadow,label.yt-img-shadow,legend.yt-img-shadow,li.yt-img-shadow,menu.yt-img-shadow,object.yt-img-shadow,ol.yt-img-shadow,p.yt-img-shadow,pre.yt-img-shadow,q.yt-img-shadow,s.yt-img-shadow,samp.yt-img-shadow,small.yt-img-shadow,span.yt-img-shadow,strike.yt-img-shadow,strong.yt-img-shadow,sub.yt-img-shadow,sup.yt-img-shadow,table.yt-img-shadow,tbody.yt-img-shadow,td.yt-img-shadow,tfoot.yt-img-shadow,th.yt-img-shadow,thead.yt-img-shadow,tr.yt-img-shadow,tt.yt-img-shadow,u.yt-img-shadow,ul.yt-img-shadow,var.yt-img-shadow {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-img-shadow[hidden] {
                        display:none!important
                    }
                    yt-img-shadow {
                        display:inline-block;
                        opacity:0;
                        transition:opacity .2s;
                        flex:none
                    }
                    yt-img-shadow.no-transition {
                        opacity:1;
                        transition:none
                    }
                    yt-img-shadow.with-placeholder {
                        background-color:transparent;
                        min-height:unset;
                        min-width:unset
                    }
                    yt-img-shadow[loaded] {
                        opacity:1
                    }
                    yt-img-shadow.empty img.yt-img-shadow {
                        visibility:hidden
                    }
                    yt-img-shadow[fit] img.yt-img-shadow,yt-img-shadow[object-fit=FILL] img.yt-img-shadow {
                        width:100%;
                        height:100%
                    }
                    yt-img-shadow[object-fit=COVER] img.yt-img-shadow {
                        width:100%;
                        height:100%;
                        -o-object-fit:cover;
                        object-fit:cover
                    }
                    yt-img-shadow[object-fit=CONTAIN] img.yt-img-shadow {
                        width:100%;
                        height:100%;
                        -o-object-fit:contain;
                        object-fit:contain
                    }
                    yt-img-shadow[object-position=LEFT] img.yt-img-shadow {
                        -o-object-position:left;
                        object-position:left
                    }
                    img.yt-img-shadow {
                        display:block;
                        margin-left:auto;
                        margin-right:auto;
                        max-height:none;
                        max-width:100%;
                        border-radius:none
                    }
                    canvas.yt-live-chat-author-badge-renderer,caption.yt-live-chat-author-badge-renderer,center.yt-live-chat-author-badge-renderer,cite.yt-live-chat-author-badge-renderer,code.yt-live-chat-author-badge-renderer,dd.yt-live-chat-author-badge-renderer,del.yt-live-chat-author-badge-renderer,dfn.yt-live-chat-author-badge-renderer,div.yt-live-chat-author-badge-renderer,dl.yt-live-chat-author-badge-renderer,dt.yt-live-chat-author-badge-renderer,em.yt-live-chat-author-badge-renderer,embed.yt-live-chat-author-badge-renderer,fieldset.yt-live-chat-author-badge-renderer,font.yt-live-chat-author-badge-renderer,form.yt-live-chat-author-badge-renderer,h1.yt-live-chat-author-badge-renderer,h2.yt-live-chat-author-badge-renderer,h3.yt-live-chat-author-badge-renderer,h4.yt-live-chat-author-badge-renderer,h5.yt-live-chat-author-badge-renderer,h6.yt-live-chat-author-badge-renderer,hr.yt-live-chat-author-badge-renderer,i.yt-live-chat-author-badge-renderer,iframe.yt-live-chat-author-badge-renderer,img.yt-live-chat-author-badge-renderer,ins.yt-live-chat-author-badge-renderer,kbd.yt-live-chat-author-badge-renderer,label.yt-live-chat-author-badge-renderer,legend.yt-live-chat-author-badge-renderer,li.yt-live-chat-author-badge-renderer,menu.yt-live-chat-author-badge-renderer,object.yt-live-chat-author-badge-renderer,ol.yt-live-chat-author-badge-renderer,p.yt-live-chat-author-badge-renderer,pre.yt-live-chat-author-badge-renderer,q.yt-live-chat-author-badge-renderer,s.yt-live-chat-author-badge-renderer,samp.yt-live-chat-author-badge-renderer,small.yt-live-chat-author-badge-renderer,span.yt-live-chat-author-badge-renderer,strike.yt-live-chat-author-badge-renderer,strong.yt-live-chat-author-badge-renderer,sub.yt-live-chat-author-badge-renderer,sup.yt-live-chat-author-badge-renderer,table.yt-live-chat-author-badge-renderer,tbody.yt-live-chat-author-badge-renderer,td.yt-live-chat-author-badge-renderer,tfoot.yt-live-chat-author-badge-renderer,th.yt-live-chat-author-badge-renderer,thead.yt-live-chat-author-badge-renderer,tr.yt-live-chat-author-badge-renderer,tt.yt-live-chat-author-badge-renderer,u.yt-live-chat-author-badge-renderer,ul.yt-live-chat-author-badge-renderer,var.yt-live-chat-author-badge-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-author-badge-renderer[hidden] {
                        display:none!important
                    }
                    yt-live-chat-author-badge-renderer {
                        display:inline-block
                    }
                    yt-live-chat-author-badge-renderer[type=moderator] {
                        color:var(--yt-live-chat-moderator-color,#5e84f1)
                    }
                    yt-live-chat-author-badge-renderer[type=owner] {
                        color:var(--yt-live-chat-owner-color,#ffd600)
                    }
                    yt-live-chat-author-badge-renderer[type=member] {
                        color:var(--yt-live-chat-sponsor-color,#107516)
                    }
                    yt-live-chat-author-badge-renderer[type=verified] {
                        color:#999
                    }
                    img.yt-live-chat-author-badge-renderer,yt-icon.yt-live-chat-author-badge-renderer {
                        display:block;
                        width:16px;
                        height:16px
                    }
                    canvas.yt-icon,caption.yt-icon,center.yt-icon,cite.yt-icon,code.yt-icon,dd.yt-icon,del.yt-icon,dfn.yt-icon,div.yt-icon,dl.yt-icon,dt.yt-icon,em.yt-icon,embed.yt-icon,fieldset.yt-icon,font.yt-icon,form.yt-icon,h1.yt-icon,h2.yt-icon,h3.yt-icon,h4.yt-icon,h5.yt-icon,h6.yt-icon,hr.yt-icon,i.yt-icon,iframe.yt-icon,img.yt-icon,ins.yt-icon,kbd.yt-icon,label.yt-icon,legend.yt-icon,li.yt-icon,menu.yt-icon,object.yt-icon,ol.yt-icon,p.yt-icon,pre.yt-icon,q.yt-icon,s.yt-icon,samp.yt-icon,small.yt-icon,span.yt-icon,strike.yt-icon,strong.yt-icon,sub.yt-icon,sup.yt-icon,table.yt-icon,tbody.yt-icon,td.yt-icon,tfoot.yt-icon,th.yt-icon,thead.yt-icon,tr.yt-icon,tt.yt-icon,u.yt-icon,ul.yt-icon,var.yt-icon {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-icon[hidden] {
                        display:none!important
                    }
                    .yt-icon-container.yt-icon,yt-icon {
                        display:inline-flex;
                        align-items:center;
                        justify-content:center;
                        position:relative;
                        vertical-align:middle;
                        fill:currentcolor;
                        stroke:none;
                        width:var(--iron-icon-width,24px);
                        height:var(--iron-icon-height,24px)
                    }
                    yt-icon.external-container {
                        display:none!important
                    }
                    canvas.yt-live-chat-author-chip,caption.yt-live-chat-author-chip,center.yt-live-chat-author-chip,cite.yt-live-chat-author-chip,code.yt-live-chat-author-chip,dd.yt-live-chat-author-chip,del.yt-live-chat-author-chip,dfn.yt-live-chat-author-chip,div.yt-live-chat-author-chip,dl.yt-live-chat-author-chip,dt.yt-live-chat-author-chip,em.yt-live-chat-author-chip,embed.yt-live-chat-author-chip,fieldset.yt-live-chat-author-chip,font.yt-live-chat-author-chip,form.yt-live-chat-author-chip,h1.yt-live-chat-author-chip,h2.yt-live-chat-author-chip,h3.yt-live-chat-author-chip,h4.yt-live-chat-author-chip,h5.yt-live-chat-author-chip,h6.yt-live-chat-author-chip,hr.yt-live-chat-author-chip,i.yt-live-chat-author-chip,iframe.yt-live-chat-author-chip,img.yt-live-chat-author-chip,ins.yt-live-chat-author-chip,kbd.yt-live-chat-author-chip,label.yt-live-chat-author-chip,legend.yt-live-chat-author-chip,li.yt-live-chat-author-chip,menu.yt-live-chat-author-chip,object.yt-live-chat-author-chip,ol.yt-live-chat-author-chip,p.yt-live-chat-author-chip,pre.yt-live-chat-author-chip,q.yt-live-chat-author-chip,s.yt-live-chat-author-chip,samp.yt-live-chat-author-chip,small.yt-live-chat-author-chip,span.yt-live-chat-author-chip,strike.yt-live-chat-author-chip,strong.yt-live-chat-author-chip,sub.yt-live-chat-author-chip,sup.yt-live-chat-author-chip,table.yt-live-chat-author-chip,tbody.yt-live-chat-author-chip,td.yt-live-chat-author-chip,tfoot.yt-live-chat-author-chip,th.yt-live-chat-author-chip,thead.yt-live-chat-author-chip,tr.yt-live-chat-author-chip,tt.yt-live-chat-author-chip,u.yt-live-chat-author-chip,ul.yt-live-chat-author-chip,var.yt-live-chat-author-chip {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-author-chip[hidden] {
                        display:none!important
                    }
                    yt-live-chat-author-chip {
                        display:inline-flex;
                        align-items:baseline
                    }
                    #author-name.yt-live-chat-author-chip {
                        box-sizing:border-box;
                        border-radius:2px;
                        color:var(--yt-live-chat-secondary-text-color);
                        font-weight:500
                    }
                    yt-live-chat-author-chip[is-highlighted] #author-name.yt-live-chat-author-chip {
                        padding:2px 4px;
                        color:var(--yt-live-chat-author-chip-verified-text-color);
                        background-color:var(--yt-live-chat-author-chip-verified-background-color)
                    }
                    #author-name.yt-live-chat-author-chip[type=moderator] {
                        color:var(--yt-live-chat-moderator-color)
                    }
                    #author-name.yt-live-chat-author-chip[type=owner],yt-live-chat-author-chip[is-highlighted] #author-name.yt-live-chat-author-chip[type=owner] {
                        background-color:#ffd600;
                        color:var(--yt-live-chat-author-chip-owner-text-color)
                    }
                    #author-name.yt-live-chat-author-chip[type=member] {
                        color:var(--yt-live-chat-sponsor-color)
                    }
                    #chip-badges.yt-live-chat-author-chip:empty {
                        display:none
                    }
                    yt-live-chat-author-chip[is-highlighted] #chat-badges.yt-live-chat-author-chip:not(:empty) {
                        margin-left:1px
                    }
                    yt-live-chat-author-badge-renderer.yt-live-chat-author-chip {
                        margin:0 0 0 2px;
                        vertical-align:sub
                    }
                    yt-live-chat-author-chip[is-highlighted] #chip-badges.yt-live-chat-author-chip yt-live-chat-author-badge-renderer.yt-live-chat-author-chip {
                        color:inherit
                    }
                    #chip-badges.yt-live-chat-author-chip yt-live-chat-author-badge-renderer.yt-live-chat-author-chip:last-of-type {
                        margin-right:-2px
                    }
                    #timestamp.yt-live-chat-membership-item-renderer {
                        display:var(--yt-live-chat-item-timestamp-display,inline);
                        margin:var(--yt-live-chat-item-timestamp-margin,0 8px 0 0);
                        color:var(--yt-live-chat-tertiary-text-color);
                        font-size:11px
                    }
                    #author-photo.yt-live-chat-membership-item-renderer {
                        display:block;
                        margin-right:16px;
                        overflow:hidden;
                        border-radius:50%;
                        flex:var(--layout-flex-none_-_flex)
                    }
                    #menu-button.yt-live-chat-membership-item-renderer {
                        width:var(--yt-live-chat-32px-icon-button_-_width);
                        height:var(--yt-live-chat-32px-icon-button_-_height);
                        padding:var(--yt-live-chat-32px-icon-button_-_padding)
                    }
                    #menu.yt-live-chat-membership-item-renderer {
                        position:absolute;
                        top:0;
                        bottom:0;
                        right:0;
                        transform:translateX(100px)
                    }
                    yt-live-chat-membership-item-renderer:hover #menu.yt-live-chat-membership-item-renderer,yt-live-chat-membership-item-renderer[menu-visible] #menu.yt-live-chat-membership-item-renderer {
                        transform:none
                    }
                    yt-live-chat-membership-item-renderer:focus-within #menu.yt-live-chat-membership-item-renderer {
                        transform:none
                    }
                    #inline-action-button-container.yt-live-chat-membership-item-renderer {
                        position:absolute;
                        top:-4px;
                        right:0;
                        bottom:-4px;
                        left:0;
                        background-color:var(--yt-live-chat-moderation-mode-hover-background-color);
                        display:none;
                        align-items:var(--layout-center-center_-_align-items);
                        justify-content:var(--layout-center-center_-_justify-content)
                    }
                    yt-live-chat-membership-item-renderer[has-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-membership-item-renderer {
                        display:var(--layout-horizontal_-_display);
                        flex-direction:var(--layout-horizontal_-_flex-direction);
                        display:var(--yt-live-chat-inline-action-button-container-display,none)
                    }
                    yt-live-chat-membership-item-renderer[has-inline-action-buttons][hide-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-membership-item-renderer {
                        display:none
                    }
                    yt-live-chat-membership-item-renderer[has-inline-action-buttons]:hover #menu.yt-live-chat-membership-item-renderer {
                        display:var(--yt-live-chat-item-with-inline-actions-context-menu-display,block)
                    }
                    #additional-inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer,#inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer {
                        --yt-button-icon-size:36px;
                        --yt-button-icon-padding:6px;
                        color:var(--yt-white);
                        border-radius:2px
                    }
                    #inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer {
                        background:var(--yt-luna-black-opacity-lighten-1)
                    }
                    #inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer:hover {
                        background:var(--yt-luna-black)
                    }
                    #additional-inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer {
                        color:var(--yt-live-chat-additional-inline-action-button-color);
                        background:var(--yt-live-chat-additional-inline-action-button-background-color)
                    }
                    #additional-inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer:hover {
                        background:var(--yt-live-chat-additional-inline-action-button-background-color-hover)
                    }
                    #additional-inline-action-buttons.yt-live-chat-membership-item-renderer:not(:empty) {
                        margin-left:32px
                    }
                    #additional-inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer:not(:first-child),#inline-action-buttons.yt-live-chat-membership-item-renderer>.yt-live-chat-membership-item-renderer:not(:first-child) {
                        margin-left:8px
                    }
                    yt-live-chat-membership-item-renderer {
                        position:relative;
                        display:block;
                        --yt-live-chat-sponsor-header-color:#0a8043;
                        --yt-live-chat-sponsor-color:#0f9d58;
                        --yt-live-chat-sponsor-text-color:#fff;
                        --yt-live-chat-item-timestamp-display:var(--yt-live-chat-paid-message-timestamp-display,none);
                        padding:4px 24px
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] {
                        padding:0;
                        --yt-live-chat-item-timestamp-display:block
                    }
                    #card.yt-live-chat-membership-item-renderer {
                        overflow:hidden;
                        font-size:14px;
                        border-radius:4px;
                        display:var(--layout-vertical_-_display);
                        flex-direction:var(--layout-vertical_-_flex-direction);
                        box-shadow:var(--shadow-elevation-2dp_-_box-shadow)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #card.yt-live-chat-membership-item-renderer {
                        border-radius:0;
                        box-shadow:none
                    }
                    #header.yt-live-chat-membership-item-renderer {
                        position:relative;
                        background-color:var(--yt-live-chat-sponsor-header-color);
                        padding:8px 16px;
                        color:#fff;
                        min-height:20px;
                        display:var(--layout-horizontal_-_display);
                        flex-direction:var(--layout-horizontal_-_flex-direction);
                        align-items:var(--layout-center_-_align-items)
                    }
                    yt-live-chat-membership-item-renderer[show-only-header] #header.yt-live-chat-membership-item-renderer {
                        background-color:var(--yt-live-chat-sponsor-color)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #header.yt-live-chat-membership-item-renderer {
                        color:var(--yt-live-chat-secondary-text-color);
                        background-color:var(--yt-live-chat-background-color);
                        align-items:var(--layout-start_-_align-items)
                    }
                    #header-content.yt-live-chat-membership-item-renderer {
                        display:var(--layout-horizontal_-_display);
                        flex-direction:var(--layout-horizontal_-_flex-direction);
                        justify-content:var(--layout-justified_-_justify-content);
                        flex:var(--layout-flex_-_flex);
                        flex-basis:var(--layout-flex_-_flex-basis);
                        align-items:var(--layout-baseline_-_align-items)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #header-content.yt-live-chat-membership-item-renderer {
                        display:var(--layout-vertical_-_display);
                        flex-direction:var(--layout-vertical_-_flex-direction)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #header-content-inner-column.yt-live-chat-membership-item-renderer {
                        margin-bottom:4px;
                        display:var(--layout-horizontal_-_display);
                        flex-direction:var(--layout-horizontal_-_flex-direction);
                        align-items:var(--layout-center_-_align-items);
                        flex:var(--layout-flex-none_-_flex)
                    }
                    #author-photo.yt-live-chat-membership-item-renderer {
                        width:40px;
                        height:40px
                    }
                    yt-icon#author-photo.yt-live-chat-membership-item-renderer {
                        display:none
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] yt-icon#author-photo.yt-live-chat-membership-item-renderer {
                        display:block
                    }
                    yt-live-chat-membership-item-renderer:not([dashboard-money-feed]) yt-live-chat-author-chip.yt-live-chat-membership-item-renderer {
                        --yt-live-chat-sponsor-color:var(--yt-live-chat-sponsor-text-color);
                        --yt-live-chat-secondary-text-color:var(--yt-live-chat-sponsor-text-color)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] yt-live-chat-author-chip.yt-live-chat-membership-item-renderer {
                        margin-right:8px;
                        font-weight:500;
                        --yt-live-chat-sponsor-color:var(--yt-live-chat-secondary-text-color)
                    }
                    #header-subtext.yt-live-chat-membership-item-renderer {
                        margin-top:2px;
                        color:hsla(0,0%,100%,.7);
                        font-weight:500;
                        font-size:15px
                    }
                    #header-subtext.yt-live-chat-membership-item-renderer:empty {
                        display:none
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #header-subtext.yt-live-chat-membership-item-renderer {
                        margin:4px 0 13px;
                        font-size:11px;
                        font-weight:400;
                        color:var(--yt-live-chat-secondary-text-color)
                    }
                    #header-primary-text.yt-live-chat-membership-item-renderer {
                        word-wrap:break-word;
                        word-break:break-word;
                        font-weight:500;
                        color:#fff
                    }
                    #header-primary-text.yt-live-chat-membership-item-renderer:empty {
                        display:none
                    }
                    yt-live-chat-membership-item-renderer[has-primary-header-text]:not([dashboard-money-feed]) #header-subtext.yt-live-chat-membership-item-renderer,yt-live-chat-membership-item-renderer[has-primary-header-text]:not([dashboard-money-feed]) yt-live-chat-author-chip.yt-live-chat-membership-item-renderer {
                        font-size:12px
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #header-primary-text.yt-live-chat-membership-item-renderer {
                        display:inline;
                        height:24px;
                        min-width:16px;
                        border-radius:12px;
                        margin-right:8px;
                        padding:0 12px;
                        background-color:var(--yt-live-chat-sponsor-color);
                        color:var(--yt-white);
                        display:var(--layout-inline_-_display,inline);
                        align-items:var(--layout-center-center_-_align-items);
                        justify-content:var(--layout-center-center_-_justify-content);
                        font-size:var(--ytd-badge_-_font-size);
                        font-weight:var(--ytd-badge_-_font-weight);
                        line-height:var(--ytd-badge_-_line-height)
                    }
                    #content.yt-live-chat-membership-item-renderer {
                        background-color:var(--yt-live-chat-sponsor-color);
                        color:var(--yt-live-chat-sponsor-text-color);
                        padding:8px 16px;
                        word-wrap:break-word;
                        word-break:break-word;
                        font-size:15px;
                        line-height:20px
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #content.yt-live-chat-membership-item-renderer {
                        background-color:unset;
                        font-size:unset;
                        color:var(--yt-live-chat-secondary-text-color);
                        padding:0 0 16px 72px
                    }
                    #content.yt-live-chat-membership-item-renderer img.yt-live-chat-membership-item-renderer {
                        width:auto;
                        height:var(--yt-live-chat-emoji-size);
                        margin:-1px 2px 1px 2px;
                        vertical-align:middle
                    }
                    #deleted-state.yt-live-chat-membership-item-renderer:empty,yt-live-chat-membership-item-renderer[show-only-header] #content.yt-live-chat-membership-item-renderer {
                        display:none
                    }
                    #deleted-state.yt-live-chat-membership-item-renderer {
                        display:block;
                        font-style:italic;
                        opacity:.7
                    }
                    a.yt-live-chat-membership-item-renderer {
                        display:inline;
                        text-decoration:underline
                    }
                    #message.yt-live-chat-membership-item-renderer a.yt-live-chat-membership-item-renderer {
                        word-break:break-all
                    }
                    #message.yt-live-chat-membership-item-renderer a.yt-live-chat-membership-item-renderer .mention.yt-live-chat-membership-item-renderer {
                        text-decoration:underline
                    }
                    #menu.yt-live-chat-membership-item-renderer {
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-sponsor-header-color) 100%);
                        border-radius:0 4px 4px 0
                    }
                    yt-live-chat-membership-item-renderer[show-only-header] #menu.yt-live-chat-membership-item-renderer {
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-sponsor-color) 100%)
                    }
                    yt-live-chat-membership-item-renderer[dashboard-money-feed] #menu.yt-live-chat-membership-item-renderer {
                        margin-top:8px;
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-background-color) 40%)
                    }
                    canvas.yt-live-chat-paid-message-renderer,caption.yt-live-chat-paid-message-renderer,center.yt-live-chat-paid-message-renderer,cite.yt-live-chat-paid-message-renderer,code.yt-live-chat-paid-message-renderer,dd.yt-live-chat-paid-message-renderer,del.yt-live-chat-paid-message-renderer,dfn.yt-live-chat-paid-message-renderer,div.yt-live-chat-paid-message-renderer,dl.yt-live-chat-paid-message-renderer,dt.yt-live-chat-paid-message-renderer,em.yt-live-chat-paid-message-renderer,embed.yt-live-chat-paid-message-renderer,fieldset.yt-live-chat-paid-message-renderer,font.yt-live-chat-paid-message-renderer,form.yt-live-chat-paid-message-renderer,h1.yt-live-chat-paid-message-renderer,h2.yt-live-chat-paid-message-renderer,h3.yt-live-chat-paid-message-renderer,h4.yt-live-chat-paid-message-renderer,h5.yt-live-chat-paid-message-renderer,h6.yt-live-chat-paid-message-renderer,hr.yt-live-chat-paid-message-renderer,i.yt-live-chat-paid-message-renderer,iframe.yt-live-chat-paid-message-renderer,img.yt-live-chat-paid-message-renderer,ins.yt-live-chat-paid-message-renderer,kbd.yt-live-chat-paid-message-renderer,label.yt-live-chat-paid-message-renderer,legend.yt-live-chat-paid-message-renderer,li.yt-live-chat-paid-message-renderer,menu.yt-live-chat-paid-message-renderer,object.yt-live-chat-paid-message-renderer,ol.yt-live-chat-paid-message-renderer,p.yt-live-chat-paid-message-renderer,pre.yt-live-chat-paid-message-renderer,q.yt-live-chat-paid-message-renderer,s.yt-live-chat-paid-message-renderer,samp.yt-live-chat-paid-message-renderer,small.yt-live-chat-paid-message-renderer,span.yt-live-chat-paid-message-renderer,strike.yt-live-chat-paid-message-renderer,strong.yt-live-chat-paid-message-renderer,sub.yt-live-chat-paid-message-renderer,sup.yt-live-chat-paid-message-renderer,table.yt-live-chat-paid-message-renderer,tbody.yt-live-chat-paid-message-renderer,td.yt-live-chat-paid-message-renderer,tfoot.yt-live-chat-paid-message-renderer,th.yt-live-chat-paid-message-renderer,thead.yt-live-chat-paid-message-renderer,tr.yt-live-chat-paid-message-renderer,tt.yt-live-chat-paid-message-renderer,u.yt-live-chat-paid-message-renderer,ul.yt-live-chat-paid-message-renderer,var.yt-live-chat-paid-message-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-paid-message-renderer[hidden] {
                        display:none!important
                    }
                    #timestamp.yt-live-chat-paid-message-renderer {
                        display:var(--yt-live-chat-item-timestamp-display,inline);
                        margin:var(--yt-live-chat-item-timestamp-margin,0 8px 0 0);
                        color:var(--yt-live-chat-tertiary-text-color);
                        font-size:11px
                    }
                    #author-photo.yt-live-chat-paid-message-renderer {
                        display:block;
                        margin-right:16px;
                        overflow:hidden;
                        border-radius:50%;
                        flex:none
                    }
                    #menu-button.yt-live-chat-paid-message-renderer {
                        width:40px;
                        height:40px;
                        padding:8px
                    }
                    #menu.yt-live-chat-paid-message-renderer {
                        position:absolute;
                        top:0;
                        bottom:0;
                        right:0;
                        transform:translateX(100px)
                    }
                    yt-live-chat-paid-message-renderer:hover #menu.yt-live-chat-paid-message-renderer,yt-live-chat-paid-message-renderer[menu-visible] #menu.yt-live-chat-paid-message-renderer {
                        transform:none
                    }
                    yt-live-chat-paid-message-renderer:focus-within #menu.yt-live-chat-paid-message-renderer {
                        transform:none
                    }
                    #inline-action-button-container.yt-live-chat-paid-message-renderer {
                        position:absolute;
                        top:-4px;
                        right:0;
                        bottom:-4px;
                        left:0;
                        background-color:var(--yt-live-chat-moderation-mode-hover-background-color);
                        display:none;
                        align-items:center;
                        justify-content:center
                    }
                    yt-live-chat-paid-message-renderer[has-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-paid-message-renderer {
                        display:flex;
                        flex-direction:row;
                        display:var(--yt-live-chat-inline-action-button-container-display,none)
                    }
                    yt-live-chat-paid-message-renderer[has-inline-action-buttons][hide-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-paid-message-renderer {
                        display:none
                    }
                    yt-live-chat-paid-message-renderer[has-inline-action-buttons]:hover #menu.yt-live-chat-paid-message-renderer {
                        display:var(--yt-live-chat-item-with-inline-actions-context-menu-display,block)
                    }
                    #additional-inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer,#inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer {
                        --yt-button-icon-size:36px;
                        --yt-button-icon-padding:6px;
                        color:#fff;
                        border-radius:2px
                    }
                    #inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer {
                        background:hsla(0,0%,7%,.8)
                    }
                    #inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer:hover {
                        background:#111
                    }
                    #additional-inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer {
                        color:var(--yt-live-chat-additional-inline-action-button-color);
                        background:var(--yt-live-chat-additional-inline-action-button-background-color)
                    }
                    #additional-inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer:hover {
                        background:var(--yt-live-chat-additional-inline-action-button-background-color-hover)
                    }
                    #additional-inline-action-buttons.yt-live-chat-paid-message-renderer:not(:empty) {
                        margin-left:32px
                    }
                    #additional-inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer:not(:first-child),#inline-action-buttons.yt-live-chat-paid-message-renderer>.yt-live-chat-paid-message-renderer:not(:first-child) {
                        margin-left:8px
                    }
                    yt-live-chat-paid-message-renderer {
                        position:relative;
                        display:block;
                        padding:4px 24px;
                        font-size:15px;
                        --yt-live-chat-paid-message-background-color:var(--yt-live-chat-paid-message-primary-color);
                        --yt-live-chat-paid-message-header-background-color:var(--yt-live-chat-paid-message-secondary-color);
                        --yt-live-chat-text-input-field-placeholder-color:var(--yt-live-chat-paid-message-color);
                        --yt-live-chat-item-timestamp-display:var(--yt-live-chat-paid-message-timestamp-display,none)
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] {
                        padding:0;
                        padding-bottom:8px;
                        --yt-live-chat-paid-message-background-color:transparent;
                        --yt-live-chat-paid-message-header-background-color:transparent;
                        --yt-live-chat-item-timestamp-display:block
                    }
                    #card.yt-live-chat-paid-message-renderer {
                        border-radius:4px;
                        display:flex;
                        flex-direction:column;
                        box-shadow:0 2px 2px 0 rgba(0,0,0,.14),0 1px 5px 0 rgba(0,0,0,.12),0 3px 1px -2px rgba(0,0,0,.2)
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #card.yt-live-chat-paid-message-renderer {
                        border-radius:0;
                        box-shadow:none
                    }
                    #header.yt-live-chat-paid-message-renderer {
                        position:relative;
                        background-color:var(--yt-live-chat-paid-message-header-background-color,#125aac);
                        color:var(--yt-live-chat-paid-message-header-color,#fff);
                        font-weight:500;
                        padding:8px 16px;
                        min-height:20px;
                        display:flex;
                        flex-direction:row;
                        align-items:center;
                        border-top-left-radius:4px;
                        border-top-right-radius:4px
                    }
                    yt-live-chat-paid-message-renderer[show-only-header] #header.yt-live-chat-paid-message-renderer {
                        border-bottom-left-radius:4px;
                        border-bottom-right-radius:4px
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #header.yt-live-chat-paid-message-renderer {
                        color:var(--yt-live-chat-secondary-text-color);
                        padding-bottom:0
                    }
                    #author-photo.yt-live-chat-paid-message-renderer {
                        width:40px;
                        height:40px
                    }
                    yt-icon#author-photo.yt-live-chat-paid-message-renderer {
                        display:none
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] yt-icon#author-photo.yt-live-chat-paid-message-renderer {
                        display:block
                    }
                    #header-content.yt-live-chat-paid-message-renderer {
                        display:flex;
                        flex-direction:row;
                        justify-content:space-between;
                        flex:1;
                        flex-basis:0.000000001px;
                        align-items:baseline
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #header-content.yt-live-chat-paid-message-renderer {
                        display:flex;
                        flex-direction:column
                    }
                    #header-content-primary-column.yt-live-chat-paid-message-renderer {
                        display:flex;
                        flex-direction:column;
                        justify-content:space-between;
                        flex:1;
                        flex-basis:0.000000001px
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #header-content-primary-column.yt-live-chat-paid-message-renderer {
                        margin-bottom:4px;
                        display:flex;
                        flex-direction:row;
                        align-items:baseline;
                        flex:none
                    }
                    #author-name.yt-live-chat-paid-message-renderer {
                        color:var(--yt-live-chat-paid-message-author-name-color,hsla(0,0%,100%,.7));
                        font-size:14px
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #author-name.yt-live-chat-paid-message-renderer {
                        margin-right:8px
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #purchase-amount.yt-live-chat-paid-message-renderer {
                        display:inline;
                        height:24px;
                        min-width:16px;
                        border-radius:12px;
                        margin-right:8px;
                        padding:0 12px;
                        background-color:var(--yt-live-chat-paid-message-primary-color);
                        color:var(--yt-live-chat-paid-message-color);
                        display:inline-flex;
                        align-items:center;
                        justify-content:center;
                        font-size:1.2rem;
                        font-weight:500;
                        line-height:1.2rem
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #author-name.yt-live-chat-paid-message-renderer {
                        display:block;
                        color:var(--yt-live-chat-secondary-text-color)
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #author-name.yt-live-chat-paid-message-renderer[is-deleted] {
                        margin:4px 0 0;
                        order:1
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #author-name.yt-live-chat-paid-message-renderer[is-deleted].yt-live-chat-paid-message-renderer:before {
                        content:"â€‹";
                        display:inline;
                        width:0
                    }
                    #menu.yt-live-chat-paid-message-renderer {
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-paid-message-header-background-color,#125aac) 100%);
                        border-radius:0 4px 4px 0
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #menu.yt-live-chat-paid-message-renderer {
                        margin-top:8px;
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-background-color) 40%)
                    }
                    yt-live-chat-paid-message-renderer[allow-animations] #content.yt-live-chat-paid-message-renderer,yt-live-chat-paid-message-renderer[allow-animations] #header.yt-live-chat-paid-message-renderer {
                        transition-property:background-color,color;
                        transition-duration:.2s
                    }
                    #content.yt-live-chat-paid-message-renderer {
                        background-color:var(--yt-live-chat-paid-message-background-color,#1565c0);
                        color:var(--yt-live-chat-paid-message-color,#fff);
                        padding:8px 16px;
                        word-wrap:break-word;
                        word-break:break-word;
                        border-bottom-left-radius:4px;
                        border-bottom-right-radius:4px
                    }
                    #content.yt-live-chat-paid-message-renderer img.yt-live-chat-paid-message-renderer {
                        width:auto;
                        height:var(--yt-live-chat-emoji-size);
                        margin:-1px 2px 1px 2px;
                        vertical-align:middle
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #content.yt-live-chat-paid-message-renderer {
                        padding:0;
                        padding-left:72px;
                        color:var(--yt-live-chat-secondary-text-color)
                    }
                    yt-live-chat-paid-message-renderer[show-only-header] #content.yt-live-chat-paid-message-renderer {
                        visibility:hidden;
                        padding:0
                    }
                    a.yt-live-chat-paid-message-renderer {
                        display:inline;
                        text-decoration:underline
                    }
                    #message.yt-live-chat-paid-message-renderer a.yt-live-chat-paid-message-renderer {
                        word-break:break-all
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #message.yt-live-chat-paid-message-renderer {
                        margin-top:4px
                    }
                    #message.yt-live-chat-paid-message-renderer a.yt-live-chat-paid-message-renderer .mention.yt-live-chat-paid-message-renderer {
                        text-decoration:underline
                    }
                    #author-name.yt-live-chat-paid-message-renderer:empty:not([is-deleted]).yt-live-chat-paid-message-renderer,#deleted-state.yt-live-chat-paid-message-renderer:empty,#message.yt-live-chat-paid-message-renderer:empty {
                        display:none
                    }
                    #deleted-state.yt-live-chat-paid-message-renderer {
                        display:block;
                        font-style:italic;
                        opacity:.7
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #deleted-state.yt-live-chat-paid-message-renderer[is-deleted] {
                        margin-top:4px
                    }
                    yt-live-chat-paid-message-renderer[dashboard-money-feed] #author-name.yt-live-chat-paid-message-renderer {
                        flex:none
                    }
                    yt-live-chat-paid-message-renderer[show-footer-divider] #footer.yt-live-chat-paid-message-renderer:before {
                        content:"";
                        display:flex;
                        border-top:1px solid rgba(0,0,0,.12);
                        margin:8px 0
                    }
                    yt-live-chat-paid-message-renderer[is-user-editable] #footer.yt-live-chat-paid-message-renderer:not(:empty) {
                        padding-top:8px
                    }
                    canvas.yt-live-chat-ticker-renderer,caption.yt-live-chat-ticker-renderer,center.yt-live-chat-ticker-renderer,cite.yt-live-chat-ticker-renderer,code.yt-live-chat-ticker-renderer,dd.yt-live-chat-ticker-renderer,del.yt-live-chat-ticker-renderer,dfn.yt-live-chat-ticker-renderer,div.yt-live-chat-ticker-renderer,dl.yt-live-chat-ticker-renderer,dt.yt-live-chat-ticker-renderer,em.yt-live-chat-ticker-renderer,embed.yt-live-chat-ticker-renderer,fieldset.yt-live-chat-ticker-renderer,font.yt-live-chat-ticker-renderer,form.yt-live-chat-ticker-renderer,h1.yt-live-chat-ticker-renderer,h2.yt-live-chat-ticker-renderer,h3.yt-live-chat-ticker-renderer,h4.yt-live-chat-ticker-renderer,h5.yt-live-chat-ticker-renderer,h6.yt-live-chat-ticker-renderer,hr.yt-live-chat-ticker-renderer,i.yt-live-chat-ticker-renderer,iframe.yt-live-chat-ticker-renderer,img.yt-live-chat-ticker-renderer,ins.yt-live-chat-ticker-renderer,kbd.yt-live-chat-ticker-renderer,label.yt-live-chat-ticker-renderer,legend.yt-live-chat-ticker-renderer,li.yt-live-chat-ticker-renderer,menu.yt-live-chat-ticker-renderer,object.yt-live-chat-ticker-renderer,ol.yt-live-chat-ticker-renderer,p.yt-live-chat-ticker-renderer,pre.yt-live-chat-ticker-renderer,q.yt-live-chat-ticker-renderer,s.yt-live-chat-ticker-renderer,samp.yt-live-chat-ticker-renderer,small.yt-live-chat-ticker-renderer,span.yt-live-chat-ticker-renderer,strike.yt-live-chat-ticker-renderer,strong.yt-live-chat-ticker-renderer,sub.yt-live-chat-ticker-renderer,sup.yt-live-chat-ticker-renderer,table.yt-live-chat-ticker-renderer,tbody.yt-live-chat-ticker-renderer,td.yt-live-chat-ticker-renderer,tfoot.yt-live-chat-ticker-renderer,th.yt-live-chat-ticker-renderer,thead.yt-live-chat-ticker-renderer,tr.yt-live-chat-ticker-renderer,tt.yt-live-chat-ticker-renderer,u.yt-live-chat-ticker-renderer,ul.yt-live-chat-ticker-renderer,var.yt-live-chat-ticker-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-ticker-renderer[hidden] {
                        display:none!important
                    }
                    yt-live-chat-ticker-renderer {
                        display:block;
                        background-color:var(--yt-live-chat-header-background-color)
                    }
                    #container.yt-live-chat-ticker-renderer {
                        position:relative
                    }
                    #items.yt-live-chat-ticker-renderer {
                        height:32px;
                        overflow:hidden;
                        white-space:nowrap;
                        padding:0 24px 8px 24px
                    }
                    #items.yt-live-chat-ticker-renderer>.yt-live-chat-ticker-renderer {
                        margin-right:8px
                    }
                    #left-arrow-container.yt-live-chat-ticker-renderer {
                        background:linear-gradient(to right,var(--yt-live-chat-ticker-arrow-background) 0,var(--yt-live-chat-ticker-arrow-background) 52px,transparent 60px);
                        left:0;
                        padding:0 16px 0 12px
                    }
                    #right-arrow-container.yt-live-chat-ticker-renderer {
                        background:linear-gradient(to left,var(--yt-live-chat-ticker-arrow-background) 0,var(--yt-live-chat-ticker-arrow-background) 52px,transparent 60px);
                        right:0;
                        padding:0 12px 0 16px
                    }
                    #container.yt-live-chat-ticker-renderer:hover #left-arrow-container.yt-live-chat-ticker-renderer,#container.yt-live-chat-ticker-renderer:hover #right-arrow-container.yt-live-chat-ticker-renderer {
                        opacity:1
                    }
                    #left-arrow-container.yt-live-chat-ticker-renderer,#right-arrow-container.yt-live-chat-ticker-renderer {
                        height:32px;
                        opacity:0;
                        position:absolute;
                        text-align:center;
                        top:0;
                        transition:opacity .3s .1s
                    }
                    yt-icon.yt-live-chat-ticker-renderer {
                        background-color:#2196f3;
                        border-radius:999px;
                        color:#fff;
                        cursor:pointer;
                        height:24px;
                        padding:4px;
                        width:24px
                    }
                    canvas.yt-live-chat-ticker-paid-message-item-renderer,caption.yt-live-chat-ticker-paid-message-item-renderer,center.yt-live-chat-ticker-paid-message-item-renderer,cite.yt-live-chat-ticker-paid-message-item-renderer,code.yt-live-chat-ticker-paid-message-item-renderer,dd.yt-live-chat-ticker-paid-message-item-renderer,del.yt-live-chat-ticker-paid-message-item-renderer,dfn.yt-live-chat-ticker-paid-message-item-renderer,div.yt-live-chat-ticker-paid-message-item-renderer,dl.yt-live-chat-ticker-paid-message-item-renderer,dt.yt-live-chat-ticker-paid-message-item-renderer,em.yt-live-chat-ticker-paid-message-item-renderer,embed.yt-live-chat-ticker-paid-message-item-renderer,fieldset.yt-live-chat-ticker-paid-message-item-renderer,font.yt-live-chat-ticker-paid-message-item-renderer,form.yt-live-chat-ticker-paid-message-item-renderer,h1.yt-live-chat-ticker-paid-message-item-renderer,h2.yt-live-chat-ticker-paid-message-item-renderer,h3.yt-live-chat-ticker-paid-message-item-renderer,h4.yt-live-chat-ticker-paid-message-item-renderer,h5.yt-live-chat-ticker-paid-message-item-renderer,h6.yt-live-chat-ticker-paid-message-item-renderer,hr.yt-live-chat-ticker-paid-message-item-renderer,i.yt-live-chat-ticker-paid-message-item-renderer,iframe.yt-live-chat-ticker-paid-message-item-renderer,img.yt-live-chat-ticker-paid-message-item-renderer,ins.yt-live-chat-ticker-paid-message-item-renderer,kbd.yt-live-chat-ticker-paid-message-item-renderer,label.yt-live-chat-ticker-paid-message-item-renderer,legend.yt-live-chat-ticker-paid-message-item-renderer,li.yt-live-chat-ticker-paid-message-item-renderer,menu.yt-live-chat-ticker-paid-message-item-renderer,object.yt-live-chat-ticker-paid-message-item-renderer,ol.yt-live-chat-ticker-paid-message-item-renderer,p.yt-live-chat-ticker-paid-message-item-renderer,pre.yt-live-chat-ticker-paid-message-item-renderer,q.yt-live-chat-ticker-paid-message-item-renderer,s.yt-live-chat-ticker-paid-message-item-renderer,samp.yt-live-chat-ticker-paid-message-item-renderer,small.yt-live-chat-ticker-paid-message-item-renderer,span.yt-live-chat-ticker-paid-message-item-renderer,strike.yt-live-chat-ticker-paid-message-item-renderer,strong.yt-live-chat-ticker-paid-message-item-renderer,sub.yt-live-chat-ticker-paid-message-item-renderer,sup.yt-live-chat-ticker-paid-message-item-renderer,table.yt-live-chat-ticker-paid-message-item-renderer,tbody.yt-live-chat-ticker-paid-message-item-renderer,td.yt-live-chat-ticker-paid-message-item-renderer,tfoot.yt-live-chat-ticker-paid-message-item-renderer,th.yt-live-chat-ticker-paid-message-item-renderer,thead.yt-live-chat-ticker-paid-message-item-renderer,tr.yt-live-chat-ticker-paid-message-item-renderer,tt.yt-live-chat-ticker-paid-message-item-renderer,u.yt-live-chat-ticker-paid-message-item-renderer,ul.yt-live-chat-ticker-paid-message-item-renderer,var.yt-live-chat-ticker-paid-message-item-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-ticker-paid-message-item-renderer[hidden] {
                        display:none!important
                    }
                    yt-live-chat-ticker-paid-message-item-renderer {
                        display:inline-block;
                        font-size:14px;
                        outline:none;
                        transition:width .2s;
                        vertical-align:top;
                        cursor:pointer;
                        -moz-user-select:none;
                        -webkit-user-select:none;
                        user-select:none
                    }
                    #container.yt-live-chat-ticker-paid-message-item-renderer {
                        border-radius:999px;
                        padding:4px
                    }
                    yt-live-chat-ticker-paid-message-item-renderer.sliding-down #container.yt-live-chat-ticker-paid-message-item-renderer {
                        opacity:.5;
                        transform:translateY(44px);
                        transition:opacity .2s,transform .2s cubic-bezier(.4,0,1,1)
                    }
                    yt-live-chat-ticker-paid-message-item-renderer.collapsing {
                        margin-right:0;
                        transition:margin-right .2s cubic-bezier(.4,0,.2,1),width .2s cubic-bezier(.4,0,.2,1)
                    }
                    yt-live-chat-ticker-paid-message-item-renderer[dimmed] {
                        opacity:.5
                    }
                    yt-img-shadow.yt-live-chat-ticker-paid-message-item-renderer {
                        margin-right:-4px;
                        overflow:hidden;
                        border-radius:50%
                    }
                    #content.yt-live-chat-ticker-paid-message-item-renderer {
                        height:24px;
                        display:flex;
                        flex-direction:row;
                        align-items:center
                    }
                    #text.yt-live-chat-ticker-paid-message-item-renderer {
                        margin:0 8px;
                        font-weight:500
                    }
                    yt-live-chat-ticker-paid-message-item-renderer[is-deleted] #author-photo.yt-live-chat-ticker-paid-message-item-renderer {
                        display:none
                    }
                    canvas.yt-live-chat-text-message-renderer,caption.yt-live-chat-text-message-renderer,center.yt-live-chat-text-message-renderer,cite.yt-live-chat-text-message-renderer,code.yt-live-chat-text-message-renderer,dd.yt-live-chat-text-message-renderer,del.yt-live-chat-text-message-renderer,dfn.yt-live-chat-text-message-renderer,div.yt-live-chat-text-message-renderer,dl.yt-live-chat-text-message-renderer,dt.yt-live-chat-text-message-renderer,em.yt-live-chat-text-message-renderer,embed.yt-live-chat-text-message-renderer,fieldset.yt-live-chat-text-message-renderer,font.yt-live-chat-text-message-renderer,form.yt-live-chat-text-message-renderer,h1.yt-live-chat-text-message-renderer,h2.yt-live-chat-text-message-renderer,h3.yt-live-chat-text-message-renderer,h4.yt-live-chat-text-message-renderer,h5.yt-live-chat-text-message-renderer,h6.yt-live-chat-text-message-renderer,hr.yt-live-chat-text-message-renderer,i.yt-live-chat-text-message-renderer,iframe.yt-live-chat-text-message-renderer,img.yt-live-chat-text-message-renderer,ins.yt-live-chat-text-message-renderer,kbd.yt-live-chat-text-message-renderer,label.yt-live-chat-text-message-renderer,legend.yt-live-chat-text-message-renderer,li.yt-live-chat-text-message-renderer,menu.yt-live-chat-text-message-renderer,object.yt-live-chat-text-message-renderer,ol.yt-live-chat-text-message-renderer,p.yt-live-chat-text-message-renderer,pre.yt-live-chat-text-message-renderer,q.yt-live-chat-text-message-renderer,s.yt-live-chat-text-message-renderer,samp.yt-live-chat-text-message-renderer,small.yt-live-chat-text-message-renderer,span.yt-live-chat-text-message-renderer,strike.yt-live-chat-text-message-renderer,strong.yt-live-chat-text-message-renderer,sub.yt-live-chat-text-message-renderer,sup.yt-live-chat-text-message-renderer,table.yt-live-chat-text-message-renderer,tbody.yt-live-chat-text-message-renderer,td.yt-live-chat-text-message-renderer,tfoot.yt-live-chat-text-message-renderer,th.yt-live-chat-text-message-renderer,thead.yt-live-chat-text-message-renderer,tr.yt-live-chat-text-message-renderer,tt.yt-live-chat-text-message-renderer,u.yt-live-chat-text-message-renderer,ul.yt-live-chat-text-message-renderer,var.yt-live-chat-text-message-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-text-message-renderer[hidden] {
                        display:none!important
                    }
                    #timestamp.yt-live-chat-text-message-renderer {
                        display:var(--yt-live-chat-item-timestamp-display,inline);
                        margin:var(--yt-live-chat-item-timestamp-margin,0 8px 0 0);
                        color:var(--yt-live-chat-tertiary-text-color);
                        font-size:11px
                    }
                    #author-photo.yt-live-chat-text-message-renderer {
                        display:block;
                        margin-right:16px;
                        overflow:hidden;
                        border-radius:50%;
                        flex:none
                    }
                    #menu-button.yt-live-chat-text-message-renderer {
                        width:40px;
                        height:40px;
                        padding:8px
                    }
                    #menu.yt-live-chat-text-message-renderer {
                        position:absolute;
                        top:0;
                        bottom:0;
                        right:0;
                        transform:translateX(100px)
                    }
                    yt-live-chat-text-message-renderer:hover #menu.yt-live-chat-text-message-renderer,yt-live-chat-text-message-renderer[menu-visible] #menu.yt-live-chat-text-message-renderer {
                        transform:none
                    }
                    yt-live-chat-text-message-renderer:focus-within #menu.yt-live-chat-text-message-renderer {
                        transform:none
                    }
                    #inline-action-button-container.yt-live-chat-text-message-renderer {
                        position:absolute;
                        top:-4px;
                        right:0;
                        bottom:-4px;
                        left:0;
                        background-color:var(--yt-live-chat-moderation-mode-hover-background-color);
                        display:none;
                        align-items:center;
                        justify-content:center
                    }
                    yt-live-chat-text-message-renderer[has-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-text-message-renderer {
                        display:flex;
                        flex-direction:row;
                        display:var(--yt-live-chat-inline-action-button-container-display,none)
                    }
                    yt-live-chat-text-message-renderer[has-inline-action-buttons][hide-inline-action-buttons]:hover #inline-action-button-container.yt-live-chat-text-message-renderer {
                        display:none
                    }
                    yt-live-chat-text-message-renderer[has-inline-action-buttons]:hover #menu.yt-live-chat-text-message-renderer {
                        display:var(--yt-live-chat-item-with-inline-actions-context-menu-display,block)
                    }
                    #additional-inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer,#inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer {
                        --yt-button-icon-size:36px;
                        --yt-button-icon-padding:6px;
                        color:#fff;
                        border-radius:2px
                    }
                    #inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer {
                        background:hsla(0,0%,7%,.8)
                    }
                    #inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer:hover {
                        background:#111
                    }
                    #additional-inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer {
                        color:var(--yt-live-chat-additional-inline-action-button-color);
                        background:var(--yt-live-chat-additional-inline-action-button-background-color)
                    }
                    #additional-inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer:hover {
                        background:var(--yt-live-chat-additional-inline-action-button-background-color-hover)
                    }
                    #additional-inline-action-buttons.yt-live-chat-text-message-renderer:not(:empty) {
                        margin-left:32px
                    }
                    #additional-inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer:not(:first-child),#inline-action-buttons.yt-live-chat-text-message-renderer>.yt-live-chat-text-message-renderer:not(:first-child) {
                        margin-left:8px
                    }
                    yt-live-chat-text-message-renderer {
                        position:relative;
                        font-size:13px;
                        padding:4px 24px;
                        overflow:hidden;
                        --yt-endpoint-color:var(--yt-live-chat-primary-text-color,#111);
                        --yt-endpoint-hover-color:var(--yt-live-chat-primary-text-color,var(--yt-endpoint-color));
                        display:flex;
                        flex-direction:row;
                        align-items:flex-start
                    }
                    yt-live-chat-text-message-renderer:hover {
                        overflow:initial
                    }
                    yt-live-chat-text-message-renderer[author-is-owner] {
                        background-color:var(--yt-live-chat-message-highlight-background-color)
                    }
                    #content.yt-live-chat-text-message-renderer {
                        -ms-align-self:center;
                        align-self:center;
                        min-width:0
                    }
                    yt-live-chat-author-chip.yt-live-chat-text-message-renderer {
                        margin-right:8px
                    }
                    #message.yt-live-chat-text-message-renderer {
                        color:var(--yt-live-chat-primary-text-color,var(--yt-primary-text-color));
                        line-height:16px;
                        overflow:hidden;
                        overflow-wrap:break-word;
                        word-wrap:break-word;
                        word-break:break-word;
                        font-style:var(--yt-live-chat-text-message-renderer-message-message-style_-_font-style);
                        opacity:var(--yt-live-chat-text-message-renderer-message-message-style_-_opacity)
                    }
                    #message.yt-live-chat-text-message-renderer .emoji.yt-live-chat-text-message-renderer {
                        width:auto;
                        height:var(--yt-live-chat-emoji-size);
                        margin:-1px 2px 1px 2px;
                        vertical-align:middle
                    }
                    a.yt-live-chat-text-message-renderer {
                        display:inline;
                        text-decoration:underline
                    }
                    #message.yt-live-chat-text-message-renderer a.yt-live-chat-text-message-renderer {
                        display:inline;
                        text-decoration:underline;
                        word-break:break-all
                    }
                    #message.yt-live-chat-text-message-renderer a.yt-live-chat-text-message-renderer .mention.yt-live-chat-text-message-renderer {
                        text-decoration:underline
                    }
                    #show-original.yt-live-chat-text-message-renderer {
                        margin-left:2px
                    }
                    #deleted-state.yt-live-chat-text-message-renderer:empty,#message.yt-live-chat-text-message-renderer:empty,#show-original.yt-live-chat-text-message-renderer:empty,yt-live-chat-text-message-renderer[is-deleted]:not([show-original]) #message.yt-live-chat-text-message-renderer,yt-live-chat-text-message-renderer[show-original] #deleted-state.yt-live-chat-text-message-renderer,yt-live-chat-text-message-renderer[show-original] #show-original.yt-live-chat-text-message-renderer {
                        display:none
                    }
                    #menu.yt-live-chat-text-message-renderer {
                        color:var(--yt-live-chat-secondary-text-color);
                        background:linear-gradient(to right,transparent,var(--yt-live-chat-background-color,#fff) 100%)
                    }
                    .mention.yt-live-chat-text-message-renderer {
                        background:var(--yt-live-chat-mention-background-color);
                        color:var(--yt-live-chat-mention-text-color);
                        padding:2px 4px;
                        border-radius:2px
                    }
                    #deleted-state.yt-live-chat-text-message-renderer,#show-original.yt-live-chat-text-message-renderer,yt-live-chat-text-message-renderer[is-deleted] #message.yt-live-chat-text-message-renderer {
                        font-style:italic;
                        color:var(--yt-live-chat-deleted-message-color,rgba(0,0,0,.5))
                    }
                    yt-live-chat-text-message-renderer[show-bar]:before {
                        content:"";
                        position:absolute;
                        display:block;
                        left:8px;
                        top:4px;
                        bottom:4px;
                        width:4px;
                        box-sizing:border-box;
                        border-radius:2px
                    }
                    yt-live-chat-text-message-renderer[is-deleted]:before {
                        background:var(--yt-live-chat-deleted-message-bar-color,rgba(0,0,0,.5))
                    }
                    yt-live-chat-text-message-renderer[is-dimmed] #message.yt-live-chat-text-message-renderer {
                        opacity:.25
                    }
                    yt-live-chat-text-message-renderer[is-dimmed]:before {
                        background:var(--yt-live-chat-error-message-color,#f44336)
                    }
                    html:not(.style-scope) {
                        --yt-live-chat-background-color:#fff;
                        --yt-live-chat-action-panel-background-color:hsla(0,0%,93%,.4);
                        --yt-live-chat-action-panel-background-color-transparent:hsla(0,0%,97%,.8);
                        --yt-live-chat-mode-change-background-color:hsla(0,0%,93%,.4);
                        --yt-live-chat-primary-text-color:#111;
                        --yt-live-chat-secondary-text-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-tertiary-text-color:hsla(0,0%,7%,.4);
                        --yt-live-chat-text-input-field-inactive-underline-color:#b8b8b8;
                        --yt-live-chat-text-input-field-placeholder-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-icon-button-color:hsla(0,0%,7%,.4);
                        --yt-live-chat-enabled-send-button-color:#4285f4;
                        --yt-live-chat-disabled-icon-button-color:hsla(0,0%,7%,.2);
                        --yt-live-chat-picker-button-color:hsla(0,0%,7%,.4);
                        --yt-live-chat-picker-button-active-color:hsla(0,0%,7%,.8);
                        --yt-live-chat-picker-button-disabled-color:var(--yt-live-chat-disabled-icon-button-color);
                        --yt-live-chat-picker-button-hover-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-mention-background-color:#ff5722;
                        --yt-live-chat-mention-text-color:#fff;
                        --yt-live-chat-deleted-message-color:rgba(0,0,0,.5);
                        --yt-live-chat-deleted-message-bar-color:hsla(0,0%,4%,.2);
                        --yt-live-chat-disabled-button-background-color:#eee;
                        --yt-live-chat-disabled-button-text-color:hsla(0,0%,7%,.4);
                        --yt-live-chat-sub-panel-background-color:#eee;
                        --yt-live-chat-sub-panel-background-color-transparent:hsla(0,0%,93%,.7);
                        --yt-live-chat-header-background-color:hsla(0,0%,93%,.4);
                        --yt-live-chat-header-button-color:#111;
                        --yt-live-chat-error-message-color:#bd523d;
                        --yt-live-chat-reconnect-message-color:hsla(0,0%,7%,.2);
                        --yt-live-chat-moderator-color:#5f84f1;
                        --yt-live-chat-owner-color:#e3a935;
                        --yt-live-chat-author-chip-owner-text-color:rgba(0,0,0,.87);
                        --yt-live-chat-author-chip-verified-background-color:#ccc;
                        --yt-live-chat-author-chip-verified-text-color:#606060;
                        --yt-live-chat-message-highlight-background-color:#f8f8f8;
                        --yt-live-chat-sponsor-color:#107516;
                        --yt-live-chat-overlay-color:rgba(0,0,0,.6);
                        --yt-live-chat-dialog-background-color:#fff;
                        --yt-live-chat-dialog-text-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-poll-choice-text-color:var(--yt-spec-text-secondary);
                        --yt-live-chat-poll-choice-border-color:var(--yt-spec-10-percent-layer);
                        --yt-live-chat-poll-choice-vote-bar-background-color:hsla(0,0%,93%,.8);
                        --yt-live-chat-poll-choice-vote-bar-background-color-selected:#f2f8ff;
                        --yt-live-chat-poll-choice-color-selected:#065fd4;
                        --yt-live-chat-moderation-mode-hover-background-color:hsla(0,0%,7%,.2);
                        --yt-live-chat-additional-inline-action-button-color:#fff;
                        --yt-live-chat-additional-inline-action-button-background-color:rgba(66,66,66,.8);
                        --yt-live-chat-additional-inline-action-button-background-color-hover:#424242;
                        --yt-formatted-string-emoji-size:24px;
                        --yt-live-chat-emoji-size:24px;
                        --yt-live-chat-text-input-field-suggestion-background-color:#fff;
                        --yt-live-chat-text-input-field-suggestion-background-color-hover:#eee;
                        --yt-live-chat-text-input-field-suggestion-text-color:#666;
                        --yt-live-chat-text-input-field-suggestion-text-color-hover:#333;
                        --yt-live-chat-ticker-arrow-background:#f8f8f8;
                        --yt-emoji-picker-category-background-color:var(--yt-live-chat-action-panel-background-color-transparent);
                        --yt-emoji-picker-category-color:var(--yt-live-chat-secondary-text-color);
                        --yt-emoji-picker-category-button-color:var(--yt-live-chat-picker-button-color);
                        --yt-emoji-picker-search-background-color:hsla(0,0%,100%,.6);
                        --yt-emoji-picker-search-color:hsla(0,0%,7%,.8);
                        --yt-emoji-picker-search-placeholder-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-slider-active-color:#2196f3;
                        --yt-live-chat-slider-container-color:#c8c8c8;
                        --yt-live-chat-slider-markers-color:#505050;
                        --yt-live-chat-toast-background-color:#333;
                        --yt-live-chat-toast-text-color:#fff;
                        --yt-live-chat-automod-button-background-color:#eee;
                        --yt-live-chat-automod-button-background-color-hover:hsla(0,0%,7%,.2);
                        --yt-live-chat-countdown-opacity:0.3;
                        --yt-live-chat-shimmer-background-color:hsla(0,0%,53%,.2);
                        --yt-live-chat-shimmer-linear-gradient:linear-gradient(0deg,hsla(0,0%,100%,0) 40%,hsla(0,0%,100%,.5) 50%,hsla(0,0%,100%,0) 65%);
                        --yt-live-chat-vem-background-color:#eee;
                        --yt-live-chat-upsell-dialog-renderer-button-padding:10px 16px;
                        --yt-live-chat-product-picker-icon-color:hsla(0,0%,7%,.6);
                        --yt-live-chat-product-picker-hover-color:rgba(17,17,16,.1);
                        --yt-live-chat-product-picker-disabled-icon-color:hsla(0,0%,7%,.4);
                        --yt-pdg-paid-stickers-tab-selection-bar-color:#065fd4;
                        --yt-pdg-paid-stickers-author-name-font-size:13px;
                        --yt-pdg-paid-stickers-margin-left:38px;
                        --layout_-_display:flex;
                        --layout-inline_-_display:inline-flex;
                        --layout-horizontal_-_display:var(--layout_-_display);
                        --layout-horizontal_-_-ms-flex-direction:row;
                        --layout-horizontal_-_-webkit-flex-direction:row;
                        --layout-horizontal_-_flex-direction:row;
                        --layout-horizontal-reverse_-_display:var(--layout_-_display);
                        --layout-horizontal-reverse_-_-ms-flex-direction:row-reverse;
                        --layout-horizontal-reverse_-_-webkit-flex-direction:row-reverse;
                        --layout-horizontal-reverse_-_flex-direction:row-reverse;
                        --layout-vertical_-_display:var(--layout_-_display);
                        --layout-vertical_-_-ms-flex-direction:column;
                        --layout-vertical_-_-webkit-flex-direction:column;
                        --layout-vertical_-_flex-direction:column;
                        --layout-vertical-reverse_-_display:var(--layout_-_display);
                        --layout-vertical-reverse_-_-ms-flex-direction:column-reverse;
                        --layout-vertical-reverse_-_-webkit-flex-direction:column-reverse;
                        --layout-vertical-reverse_-_flex-direction:column-reverse;
                        --layout-wrap_-_-ms-flex-wrap:wrap;
                        --layout-wrap_-_-webkit-flex-wrap:wrap;
                        --layout-wrap_-_flex-wrap:wrap;
                        --layout-wrap-reverse_-_-ms-flex-wrap:wrap-reverse;
                        --layout-wrap-reverse_-_-webkit-flex-wrap:wrap-reverse;
                        --layout-wrap-reverse_-_flex-wrap:wrap-reverse;
                        --layout-flex-auto_-_-ms-flex:1 1 auto;
                        --layout-flex-auto_-_-webkit-flex:1 1 auto;
                        --layout-flex-auto_-_flex:1 1 auto;
                        --layout-flex-none_-_-ms-flex:none;
                        --layout-flex-none_-_-webkit-flex:none;
                        --layout-flex-none_-_flex:none;
                        --layout-flex_-_-ms-flex:1 1 0.000000001px;
                        --layout-flex_-_-webkit-flex:1;
                        --layout-flex_-_flex:1;
                        --layout-flex_-_-webkit-flex-basis:0.000000001px;
                        --layout-flex_-_flex-basis:0.000000001px;
                        --layout-flex-2_-_-ms-flex:2;
                        --layout-flex-2_-_-webkit-flex:2;
                        --layout-flex-2_-_flex:2;
                        --layout-flex-3_-_-ms-flex:3;
                        --layout-flex-3_-_-webkit-flex:3;
                        --layout-flex-3_-_flex:3;
                        --layout-flex-4_-_-ms-flex:4;
                        --layout-flex-4_-_-webkit-flex:4;
                        --layout-flex-4_-_flex:4;
                        --layout-flex-5_-_-ms-flex:5;
                        --layout-flex-5_-_-webkit-flex:5;
                        --layout-flex-5_-_flex:5;
                        --layout-flex-6_-_-ms-flex:6;
                        --layout-flex-6_-_-webkit-flex:6;
                        --layout-flex-6_-_flex:6;
                        --layout-flex-7_-_-ms-flex:7;
                        --layout-flex-7_-_-webkit-flex:7;
                        --layout-flex-7_-_flex:7;
                        --layout-flex-8_-_-ms-flex:8;
                        --layout-flex-8_-_-webkit-flex:8;
                        --layout-flex-8_-_flex:8;
                        --layout-flex-9_-_-ms-flex:9;
                        --layout-flex-9_-_-webkit-flex:9;
                        --layout-flex-9_-_flex:9;
                        --layout-flex-10_-_-ms-flex:10;
                        --layout-flex-10_-_-webkit-flex:10;
                        --layout-flex-10_-_flex:10;
                        --layout-flex-11_-_-ms-flex:11;
                        --layout-flex-11_-_-webkit-flex:11;
                        --layout-flex-11_-_flex:11;
                        --layout-flex-12_-_-ms-flex:12;
                        --layout-flex-12_-_-webkit-flex:12;
                        --layout-flex-12_-_flex:12;
                        --layout-start_-_-ms-flex-align:start;
                        --layout-start_-_-webkit-align-items:flex-start;
                        --layout-start_-_align-items:flex-start;
                        --layout-center_-_-ms-flex-align:center;
                        --layout-center_-_-webkit-align-items:center;
                        --layout-center_-_align-items:center;
                        --layout-end_-_-ms-flex-align:end;
                        --layout-end_-_-webkit-align-items:flex-end;
                        --layout-end_-_align-items:flex-end;
                        --layout-baseline_-_-ms-flex-align:baseline;
                        --layout-baseline_-_-webkit-align-items:baseline;
                        --layout-baseline_-_align-items:baseline;
                        --layout-start-justified_-_-ms-flex-pack:start;
                        --layout-start-justified_-_-webkit-justify-content:flex-start;
                        --layout-start-justified_-_justify-content:flex-start;
                        --layout-center-justified_-_-ms-flex-pack:center;
                        --layout-center-justified_-_-webkit-justify-content:center;
                        --layout-center-justified_-_justify-content:center;
                        --layout-end-justified_-_-ms-flex-pack:end;
                        --layout-end-justified_-_-webkit-justify-content:flex-end;
                        --layout-end-justified_-_justify-content:flex-end;
                        --layout-around-justified_-_-ms-flex-pack:distribute;
                        --layout-around-justified_-_-webkit-justify-content:space-around;
                        --layout-around-justified_-_justify-content:space-around;
                        --layout-justified_-_-ms-flex-pack:justify;
                        --layout-justified_-_-webkit-justify-content:space-between;
                        --layout-justified_-_justify-content:space-between;
                        --layout-center-center_-_-ms-flex-align:var(--layout-center_-_-ms-flex-align);
                        --layout-center-center_-_-webkit-align-items:var(--layout-center_-_-webkit-align-items);
                        --layout-center-center_-_align-items:var(--layout-center_-_align-items);
                        --layout-center-center_-_-ms-flex-pack:var(--layout-center-justified_-_-ms-flex-pack);
                        --layout-center-center_-_-webkit-justify-content:var(--layout-center-justified_-_-webkit-justify-content);
                        --layout-center-center_-_justify-content:var(--layout-center-justified_-_justify-content);
                        --layout-self-start_-_-ms-align-self:flex-start;
                        --layout-self-start_-_-webkit-align-self:flex-start;
                        --layout-self-start_-_align-self:flex-start;
                        --layout-self-center_-_-ms-align-self:center;
                        --layout-self-center_-_-webkit-align-self:center;
                        --layout-self-center_-_align-self:center;
                        --layout-self-end_-_-ms-align-self:flex-end;
                        --layout-self-end_-_-webkit-align-self:flex-end;
                        --layout-self-end_-_align-self:flex-end;
                        --layout-self-stretch_-_-ms-align-self:stretch;
                        --layout-self-stretch_-_-webkit-align-self:stretch;
                        --layout-self-stretch_-_align-self:stretch;
                        --layout-self-baseline_-_-ms-align-self:baseline;
                        --layout-self-baseline_-_-webkit-align-self:baseline;
                        --layout-self-baseline_-_align-self:baseline;
                        --layout-start-aligned_-_-ms-flex-line-pack:start;
                        --layout-start-aligned_-_-ms-align-content:flex-start;
                        --layout-start-aligned_-_-webkit-align-content:flex-start;
                        --layout-start-aligned_-_align-content:flex-start;
                        --layout-end-aligned_-_-ms-flex-line-pack:end;
                        --layout-end-aligned_-_-ms-align-content:flex-end;
                        --layout-end-aligned_-_-webkit-align-content:flex-end;
                        --layout-end-aligned_-_align-content:flex-end;
                        --layout-center-aligned_-_-ms-flex-line-pack:center;
                        --layout-center-aligned_-_-ms-align-content:center;
                        --layout-center-aligned_-_-webkit-align-content:center;
                        --layout-center-aligned_-_align-content:center;
                        --layout-between-aligned_-_-ms-flex-line-pack:justify;
                        --layout-between-aligned_-_-ms-align-content:space-between;
                        --layout-between-aligned_-_-webkit-align-content:space-between;
                        --layout-between-aligned_-_align-content:space-between;
                        --layout-around-aligned_-_-ms-flex-line-pack:distribute;
                        --layout-around-aligned_-_-ms-align-content:space-around;
                        --layout-around-aligned_-_-webkit-align-content:space-around;
                        --layout-around-aligned_-_align-content:space-around;
                        --layout-block_-_display:block;
                        --layout-invisible_-_visibility:hidden!important;
                        --layout-relative_-_position:relative;
                        --layout-fit_-_position:absolute;
                        --layout-fit_-_top:0;
                        --layout-fit_-_right:0;
                        --layout-fit_-_bottom:0;
                        --layout-fit_-_left:0;
                        --layout-scroll_-_-webkit-overflow-scrolling:touch;
                        --layout-scroll_-_overflow:auto;
                        --layout-fullbleed_-_margin:0;
                        --layout-fullbleed_-_height:100vh;
                        --layout-fixed-top_-_position:fixed;
                        --layout-fixed-top_-_top:0;
                        --layout-fixed-top_-_left:0;
                        --layout-fixed-top_-_right:0;
                        --layout-fixed-right_-_position:fixed;
                        --layout-fixed-right_-_top:0;
                        --layout-fixed-right_-_right:0;
                        --layout-fixed-right_-_bottom:0;
                        --layout-fixed-bottom_-_position:fixed;
                        --layout-fixed-bottom_-_right:0;
                        --layout-fixed-bottom_-_bottom:0;
                        --layout-fixed-bottom_-_left:0;
                        --layout-fixed-left_-_position:fixed;
                        --layout-fixed-left_-_top:0;
                        --layout-fixed-left_-_bottom:0;
                        --layout-fixed-left_-_left:0
                    }
                    yt-live-chat-item-list-renderer #item-scroller,yt-live-chat-renderer {
                        height:100%
                    }
                    yt-live-chat-renderer::-webkit-scrollbar {
                        content:""
                    }
                    yt-live-chat-renderer::-webkit-scrollbar-thumb {
                        background-color:hsla(0,0%,53%,.2);
                        border:2px solid #fcfcfc;
                        min-height:30px
                    }
                    yt-live-chat-renderer::-webkit-scrollbar-track {
                        background-color:#fcfcfc
                    }
                    canvas.yt-live-chat-renderer,caption.yt-live-chat-renderer,center.yt-live-chat-renderer,cite.yt-live-chat-renderer,code.yt-live-chat-renderer,dd.yt-live-chat-renderer,del.yt-live-chat-renderer,dfn.yt-live-chat-renderer,div.yt-live-chat-renderer,dl.yt-live-chat-renderer,dt.yt-live-chat-renderer,em.yt-live-chat-renderer,embed.yt-live-chat-renderer,fieldset.yt-live-chat-renderer,font.yt-live-chat-renderer,form.yt-live-chat-renderer,h1.yt-live-chat-renderer,h2.yt-live-chat-renderer,h3.yt-live-chat-renderer,h4.yt-live-chat-renderer,h5.yt-live-chat-renderer,h6.yt-live-chat-renderer,hr.yt-live-chat-renderer,i.yt-live-chat-renderer,iframe.yt-live-chat-renderer,img.yt-live-chat-renderer,ins.yt-live-chat-renderer,kbd.yt-live-chat-renderer,label.yt-live-chat-renderer,legend.yt-live-chat-renderer,li.yt-live-chat-renderer,menu.yt-live-chat-renderer,object.yt-live-chat-renderer,ol.yt-live-chat-renderer,p.yt-live-chat-renderer,pre.yt-live-chat-renderer,q.yt-live-chat-renderer,s.yt-live-chat-renderer,samp.yt-live-chat-renderer,small.yt-live-chat-renderer,span.yt-live-chat-renderer,strike.yt-live-chat-renderer,strong.yt-live-chat-renderer,sub.yt-live-chat-renderer,sup.yt-live-chat-renderer,table.yt-live-chat-renderer,tbody.yt-live-chat-renderer,td.yt-live-chat-renderer,tfoot.yt-live-chat-renderer,th.yt-live-chat-renderer,thead.yt-live-chat-renderer,tr.yt-live-chat-renderer,tt.yt-live-chat-renderer,u.yt-live-chat-renderer,ul.yt-live-chat-renderer,var.yt-live-chat-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-renderer[hidden] {
                        display:none!important
                    }
                    yt-live-chat-renderer {
                        font-size:13px;
                        --yt-emoji-picker-renderer-height:180px;
                        --yt-button-default-text-color:var(--yt-live-chat-button-default-text-color);
                        --yt-button-default-background-color:var(--yt-live-chat-button-default-background-color);
                        --yt-button-dark-text-color:var(--yt-live-chat-button-dark-text-color);
                        --yt-button-dark-background-color:var(--yt-live-chat-button-dark-background-color);
                        --yt-button-payment-background-color:var(--yt-live-chat-sponsor-color);
                        position:relative;
                        background:var(--yt-live-chat-background-color);
                        color:var(--yt-live-chat-primary-text-color);
                        overflow:hidden;
                        z-index:0;
                        display:flex;
                        flex-direction:column
                    }
                    yt-live-chat-renderer[hide-timestamps] {
                        --yt-live-chat-item-timestamp-display:none
                    }
                    #separator.yt-live-chat-renderer {
                        border-bottom:var(--yt-live-chat-header-bottom-border,none)
                    }
                    #content-pages.yt-live-chat-renderer {
                        display:flex;
                        flex-direction:column;
                        flex:1;
                        flex-basis:0.000000001px
                    }
                    #panel-pages.yt-live-chat-renderer {
                        max-height:100%;
                        overflow-x:hidden;
                        overflow-y:auto
                    }
                    #contents.yt-live-chat-renderer {
                        overflow:hidden;
                        position:relative;
                        z-index:0
                    }
                    #chat-messages.yt-live-chat-renderer,#contents.yt-live-chat-renderer,#item-list.yt-live-chat-renderer {
                        display:flex;
                        flex-direction:column;
                        flex:1;
                        flex-basis:0.000000001px
                    }
                    #ticker.yt-live-chat-renderer {
                        z-index:1
                    }
                    #chat.yt-live-chat-renderer {
                        position:relative;
                        display:flex;
                        flex-direction:column;
                        flex:1;
                        flex-basis:0.000000001px
                    }
                    #chat.yt-live-chat-renderer:after {
                        content:"";
                        display:none;
                        animation:gradient-slide 1.2s ease infinite;
                        animation-name:gradient-slide;
                        background-color:var(--yt-live-chat-shimmer-background-color);
                        background-image:var(--yt-live-chat-shimmer-linear-gradient);
                        background-size:300% 300%;
                        transform:rotateX(180deg);
                        position:absolute;
                        top:0;
                        right:0;
                        bottom:0;
                        left:0
                    }
                    yt-live-chat-renderer[loading] #chat.yt-live-chat-renderer:after {
                        display:block
                    }
                    yt-live-chat-pinned-message-renderer.yt-live-chat-renderer {
                        bottom:0;
                        left:0;
                        position:absolute;
                        right:0;
                        top:0
                    }
                    yt-live-chat-item-list-renderer.yt-live-chat-renderer,yt-live-chat-ninja-message-renderer.yt-live-chat-renderer {
                        flex:1;
                        flex-basis:0.000000001px
                    }
                    #action-panel.yt-live-chat-renderer {
                        position:absolute;
                        bottom:0;
                        left:0;
                        right:0;
                        overflow:hidden
                    }
                    yt-live-chat-renderer[has-action-panel-renderer] yt-live-chat-action-panel-renderer.yt-live-chat-renderer {
                        animation:slideUp cubic-bezier(.05,0,0,1) forwards;
                        animation-duration:.5s
                    }
                    #action-panel-backdrop.yt-live-chat-renderer {
                        position:absolute;
                        top:0;
                        right:0;
                        bottom:0;
                        left:0;
                        visibility:hidden
                    }
                    yt-live-chat-renderer[has-action-panel-renderer] #action-panel-backdrop.yt-live-chat-renderer {
                        visibility:visible;
                        animation:fadeIn cubic-bezier(.05,0,0,1) forwards;
                        animation-duration:.5s
                    }
                    #input-panel.yt-live-chat-renderer {
                        flex:none
                    }
                    #input-panel.yt-live-chat-renderer:not(:empty) {
                        border-top:var(--yt-live-chat-action-panel-top-border,none)
                    }
                    .hide-on-collapse.yt-live-chat-renderer {
                        transition:opacity .3s
                    }
                    yt-live-chat-renderer[collapsed] .hide-on-collapse.yt-live-chat-renderer {
                        opacity:0
                    }
                    #loading.yt-live-chat-renderer {
                        height:387px;
                        background-color:var(--yt-live-chat-action-panel-background-color);
                        display:flex;
                        flex-direction:column;
                        align-items:center;
                        justify-content:center
                    }
                    #loading.yt-live-chat-renderer>paper-spinner-lite.yt-live-chat-renderer {
                        --paper-spinner-color:var(--yt-live-chat-primary-text-color)
                    }
                    #nitrate-promo.yt-live-chat-renderer>.yt-live-chat-renderer {
                        background:var(--yt-live-chat-overlay-color);
                        z-index:3;
                        position:absolute;
                        top:0;
                        right:0;
                        bottom:0;
                        left:0
                    }
                    @keyframes gradient-slide {
                        0% {
                        background-position:100% 100%
                    }
                    to {
                        background-position:0 0
                    }
                    }@keyframes slideUp {
                        0% {
                        transform:translateY(15%);
                        opacity:0
                    }
                    to {
                        transform:translateY(0);
                        opacity:1
                    }
                    }@keyframes fadeIn {
                        0% {
                        background-color:transparent
                    }
                    to {
                        background-color:rgba(0,0,0,.6)
                    }
                    }canvas.yt-live-chat-item-list-renderer,caption.yt-live-chat-item-list-renderer,center.yt-live-chat-item-list-renderer,cite.yt-live-chat-item-list-renderer,code.yt-live-chat-item-list-renderer,dd.yt-live-chat-item-list-renderer,del.yt-live-chat-item-list-renderer,dfn.yt-live-chat-item-list-renderer,div.yt-live-chat-item-list-renderer,dl.yt-live-chat-item-list-renderer,dt.yt-live-chat-item-list-renderer,em.yt-live-chat-item-list-renderer,embed.yt-live-chat-item-list-renderer,fieldset.yt-live-chat-item-list-renderer,font.yt-live-chat-item-list-renderer,form.yt-live-chat-item-list-renderer,h1.yt-live-chat-item-list-renderer,h2.yt-live-chat-item-list-renderer,h3.yt-live-chat-item-list-renderer,h4.yt-live-chat-item-list-renderer,h5.yt-live-chat-item-list-renderer,h6.yt-live-chat-item-list-renderer,hr.yt-live-chat-item-list-renderer,i.yt-live-chat-item-list-renderer,iframe.yt-live-chat-item-list-renderer,img.yt-live-chat-item-list-renderer,ins.yt-live-chat-item-list-renderer,kbd.yt-live-chat-item-list-renderer,label.yt-live-chat-item-list-renderer,legend.yt-live-chat-item-list-renderer,li.yt-live-chat-item-list-renderer,menu.yt-live-chat-item-list-renderer,object.yt-live-chat-item-list-renderer,ol.yt-live-chat-item-list-renderer,p.yt-live-chat-item-list-renderer,pre.yt-live-chat-item-list-renderer,q.yt-live-chat-item-list-renderer,s.yt-live-chat-item-list-renderer,samp.yt-live-chat-item-list-renderer,small.yt-live-chat-item-list-renderer,span.yt-live-chat-item-list-renderer,strike.yt-live-chat-item-list-renderer,strong.yt-live-chat-item-list-renderer,sub.yt-live-chat-item-list-renderer,sup.yt-live-chat-item-list-renderer,table.yt-live-chat-item-list-renderer,tbody.yt-live-chat-item-list-renderer,td.yt-live-chat-item-list-renderer,tfoot.yt-live-chat-item-list-renderer,th.yt-live-chat-item-list-renderer,thead.yt-live-chat-item-list-renderer,tr.yt-live-chat-item-list-renderer,tt.yt-live-chat-item-list-renderer,u.yt-live-chat-item-list-renderer,ul.yt-live-chat-item-list-renderer,var.yt-live-chat-item-list-renderer {
                        margin:0;
                        padding:0;
                        border:0;
                        background:transparent
                    }
                    .yt-live-chat-item-list-renderer[hidden] {
                        display:none!important
                    }
                    yt-live-chat-item-list-renderer {
                        position:relative;
                        display:block;
                        overflow:hidden;
                        z-index:0
                    }
                    yt-live-chat-item-list-renderer[moderation-mode-enabled] {
                        --yt-live-chat-item-with-inline-actions-context-menu-display:none;
                        --yt-live-chat-inline-action-button-container-display:flex
                    }
                    #contents.yt-live-chat-item-list-renderer,#empty-state-message.yt-live-chat-item-list-renderer {
                        position:absolute;
                        top:0;
                        right:0;
                        bottom:0;
                        left:0;
                        display:flex;
                        flex-direction:column
                    }
                    #empty-state-message.yt-live-chat-item-list-renderer {
                        justify-content:center
                    }
                    #empty-state-message.yt-live-chat-item-list-renderer>yt-live-chat-message-renderer.yt-live-chat-item-list-renderer {
                        color:var(--yt-live-chat-tertiary-text-color);
                        background:transparent;
                        font-size:18px;
                        --yt-live-chat-message-renderer-text-align:center
                    }
                    yt-icon-button.yt-live-chat-item-list-renderer {
                        background-color:#2196f3;
                        border-radius:999px;
                        bottom:0;
                        color:#fff;
                        cursor:pointer;
                        width:32px;
                        height:32px;
                        margin:0 calc(50% - 16px) 8px calc(50% - 16px);
                        padding:4px;
                        position:absolute;
                        transition-property:bottom;
                        transition-timing-function:cubic-bezier(0,0,.2,1);
                        transition-duration:.15s;
                        box-shadow:0 2px 2px 0 rgba(0,0,0,.14),0 1px 5px 0 rgba(0,0,0,.12),0 3px 1px -2px rgba(0,0,0,.2)
                    }
                    yt-icon-button.yt-live-chat-item-list-renderer[disabled] {
                        bottom:-42px;
                        color:#fff;
                        transition-timing-function:cubic-bezier(.4,0,1,1)
                    }
                    #item-scroller.yt-live-chat-item-list-renderer {
                        flex:1;
                        flex-basis:0.000000001px;
                        overflow-x:hidden;
                        overflow-y:hidden;
                        padding-right:var(--scrollbar-width)
                    }
                    yt-live-chat-item-list-renderer[allow-scroll] #item-scroller.yt-live-chat-item-list-renderer {
                        overflow-y:scroll;
                        padding-right:0
                    }
                    #item-offset.yt-live-chat-item-list-renderer {
                        position:relative
                    }
                    #item-scroller.animated.yt-live-chat-item-list-renderer #item-offset.yt-live-chat-item-list-renderer {
                        overflow:hidden
                    }
                    #items.yt-live-chat-item-list-renderer {
                        flex:1;
                        flex-basis:0.000000001px;
                        padding:var(--yt-live-chat-item-list-renderer-padding,4px 0)
                    }
                    #items.yt-live-chat-item-list-renderer>.yt-live-chat-item-list-renderer:not(:first-child) {
                        border-top:var(--yt-live-chat-item-list-item-border,none)
                    }
                    #item-scroller.animated.yt-live-chat-item-list-renderer #items.yt-live-chat-item-list-renderer {
                        bottom:0;
                        left:0;
                        position:absolute;
                        right:0;
                        transform:translateY(0)
                    }
                    #docked-messages.yt-live-chat-item-list-renderer {
                        z-index:1;
                        position:absolute;
                        left:0;
                        right:0;
                        top:0
                    }
                    yt-live-chat-paid-sticker-renderer.yt-live-chat-item-list-renderer {
                        padding:4px 24px
                    }
                    yt-live-chat-paid-sticker-renderer.yt-live-chat-item-list-renderer[dashboard-money-feed] {
                        padding:8px 16px
                    }
                </style>
        <!--        <link href="./BliveChatJoiLike.css" rel="stylesheet">-->
        <!--        <link href="./BliveChatlegacy.css" rel="stylesheet">-->
        <!--        <link href="./BliveChatWeixin.css" rel="stylesheet">-->
        <!--        <link href="./openlivechat.css" rel="stylesheet">-->
                <style></style>
            </head>
            <body inject_video_svd="true">
                <div id="app">
                    <yt-live-chat-renderer class="style-scope yt-live-chat-app" hide-timestamps="" style="--scrollbar-width: 11px;">
                        <!---->
                        <yt-live-chat-ticker-renderer class="style-scope yt-live-chat-renderer">
                            <div class="style-scope yt-live-chat-ticker-renderer" dir="ltr" id="container">
                                <div class="style-scope yt-live-chat-ticker-renderer" id="items">
                                    <!-- 付费消息将在这里动态添加 -->
                                </div>
                            </div><!---->
                        </yt-live-chat-ticker-renderer>
                        <yt-live-chat-item-list-renderer allow-scroll="" class="style-scope yt-live-chat-renderer">
                            <div class="style-scope yt-live-chat-item-list-renderer animated" id="item-scroller">
                                <div class="style-scope yt-live-chat-item-list-renderer" id="item-offset" style="height: 4733px;">
                                    <div class="style-scope yt-live-chat-item-list-renderer" id="items" style="overflow: hidden; transform: translateY(0px);">
                                        <!-- 弹幕消息将在这里动态添加 -->
                                    </div>
                                </div>
                            </div>
                        </yt-live-chat-item-list-renderer>
                    </yt-live-chat-renderer>
                </div>
        <!--        <script src="./obsbilidanmu.js">-->
                <script>
                    const tickerContainer = document.querySelector('.style-scope.yt-live-chat-ticker-renderer#items');
                    const itemContainer = document.querySelector('.style-scope.yt-live-chat-item-list-renderer#items');
                    const scrollableContainer = document.querySelector('.style-scope.yt-live-chat-item-list-renderer.animated#item-scroller');
                    class PaidMessageTicker {
                        constructor(options = {}) {
                            this.config = {
                                tickerMessage: 'CN¥39.00',
                                facePicture: 'https://static.hdslb.com/images/member/noface.gif',
                                messagePrimaryColor: 'rgb(29, 233, 182)',
                                messageSecondaryColor: 'rgb(0, 191, 165)',
                                initialPercentage: 100,
                                countdownDuration: 10000,
                                countdownInterval: 50,
                                onRemove: null,
                                onUpdate: null,

                                ...options
                            };

                            this.currentPercentage = this.config.initialPercentage;
                            this.countdownInterval = null;
                            this.startTime = null;
                            this.element = null;
                            this.containerEl = null;

                            this.init();
                        }

                        init() {
                            this.createElement();
                            this.startCountdown();
                        }

                        createElement() {
                            this.element = document.createElement('yt-live-chat-ticker-paid-message-item-renderer');
                            this.element.className = 'style-scope yt-live-chat-ticker-renderer';
                            this.element.style.overflow = 'hidden';
                            this.element.style.width = "fit-content";
                            this.element.tabIndex = 0;

                            const container = document.createElement('div');
                            container.className = 'style-scope yt-live-chat-ticker-paid-message-item-renderer';
                            container.dir = 'ltr';
                            container.id = 'container';

                            const content = document.createElement('div');
                            content.className = 'style-scope yt-live-chat-ticker-paid-message-item-renderer';
                            content.id = 'content';
                            content.style.color = this.getTextColor();
                            content.style.border = `3px solid ${this.config.messageSecondaryColor}`;
                            content.style.setProperty('background', this.config.messagePrimaryColor, 'important');
                            content.style.setProperty('border-radius', '50px', 'important');
                            content.style.width = 'fit-content';
                            content.style.padding = '0 0 0 5px';

                            const photo = document.createElement('yt-img-shadow');
                            photo.className = 'no-transition style-scope yt-live-chat-ticker-paid-message-item-renderer';
                            photo.setAttribute('height', '24');
                            photo.setAttribute('width', '24');
                            photo.setAttribute('loaded', '');
                            photo.id = 'author-photo';
                            photo.style.backgroundColor = 'transparent';

                            const img = document.createElement('img');
                            img.alt = '';
                            img.className = 'style-scope yt-img-shadow';
                            img.height = 24;
                            img.width = 24;
                            img.id = 'img';
                            img.src = this.config.facePicture;
                            photo.appendChild(img);

                            const textSpan = document.createElement('span');
                            textSpan.className = 'style-scope yt-live-chat-ticker-paid-message-item-renderer';
                            textSpan.dir = 'ltr';
                            textSpan.id = 'text';
                            textSpan.textContent = this.config.tickerMessage;

                            content.appendChild(photo);
                            content.appendChild(textSpan);
                            container.appendChild(content);
                            this.element.appendChild(container);
                            this.containerEl = container;

                            this.updateElement();
                        }

                        updateElement() {
                            if (!this.containerEl) return;
                            const gradientStyle = `linear-gradient(90deg, ${this.config.messagePrimaryColor}, ${this.config.messagePrimaryColor} ${this.currentPercentage}%, ${this.config.messageSecondaryColor} ${this.currentPercentage}%, ${this.config.messageSecondaryColor})`;
                            this.containerEl.style.background = gradientStyle;
                        }

                        getTextColor() {
                            const primaryColor = this.config.messagePrimaryColor;
                            const rgbMatch = primaryColor.match(/rgba?\((\d+),\s*(\d+),\s*(\d+)/);

                            if (rgbMatch) {
                                const r = parseInt(rgbMatch[1]);
                                const g = parseInt(rgbMatch[2]);
                                const b = parseInt(rgbMatch[3]);
                                const brightness = (r * 0.299 + g * 0.587 + b * 0.114) / 255;
                                return brightness > 0.5 ? 'rgb(0, 0, 0)' : 'rgb(255, 255, 255)';
                            }

                            return 'rgb(255, 255, 255)'; // 默认白色
                        }

                        startCountdown() {
                            this.startTime = Date.now();

                            this.countdownInterval = setInterval(() => {
                                const elapsed = Date.now() - this.startTime;
                                const progress = elapsed / this.config.countdownDuration;

                                this.currentPercentage = Math.max(1, this.config.initialPercentage - (progress * (this.config.initialPercentage - 1)));

                                this.updateElement();

                                if (this.config.onUpdate) {
                                    this.config.onUpdate(this.currentPercentage, this);
                                }

                                if (this.currentPercentage <= 1) {
                                    this.remove();
                                }
                            }, this.config.countdownInterval);
                        }

                        remove() {
                            if (this.countdownInterval) {
                                clearInterval(this.countdownInterval);
                                this.countdownInterval = null;
                            }

                            if (this.element && this.element.parentNode) {
                                this.element.parentNode.removeChild(this.element);
                            }

                            if (this.config.onRemove) {
                                this.config.onRemove(this);
                            }
                        }
                        setPercentage(percentage) {
                            this.currentPercentage = Math.max(1, Math.min(100, percentage));
                            this.updateElement();
                        }

                        getElement() {
                            return this.element;
                        }

                        destroy() {
                            this.remove();
                        }
                    }

                    class PaidMessageTickerManager {
                        constructor() {
                            this.tickers = new Set();
                        }


                        createTicker(options) {
                            const ticker = new PaidMessageTicker({
                                ...options,
                                onRemove: (removedTicker) => {
                                    this.tickers.delete(removedTicker);
                                    if (options.onRemove) {
                                        options.onRemove(removedTicker);
                                    }
                                }
                            });

                            this.tickers.add(ticker);

                            return ticker;
                        }

                        removeAll() {
                            this.tickers.forEach(ticker => ticker.destroy());
                            this.tickers.clear();
                        }

                        getCount() {
                            return this.tickers.size;
                        }
                    }

                    const manager = new PaidMessageTickerManager();

                    class YouTubeChatMessageBuilder {
                        constructor() {
                            this.TextMessages = new Set();
                            this.PaidMessages = new Set();
                            this.MembershipMessages = new Set();
                        }

                        createTextMessage(data) {
                            this.TextMessageData = {
                                uName: '', // 昵称
                                uId: '', // id
                                facePicture: 'https://static.hdslb.com/images/member/noface.gif',
                                facePictureX: '',  // 头像宽度px
                                facePictureY: '',  // 头像高度px
                                identityTitle: '', // 身份头衔：管理员 moderator，船员 member，主播 owner，普通为空
                                privilegeLevel: '0', // 特权级别 1,2,3,0
                                fleetTitle: '',  // 舰队称号
                                fanMedalName: '', // 粉丝勋章名称
                                fanMedalLevel: '0', //粉丝勋章等级
                                fanMedalColorStart: '', // 粉丝勋章开始颜色
                                fanMedalColorEnd: '', // 粉丝勋章结束颜色
                                fanMedalColorBorder: '', // 粉丝勋章边框颜色
                                fanMedalColorText: '', // 粉丝勋章文本色
                                fanMedalColorLevel: '', // 粉丝勋章等级颜色
                                fanMedalTextSize: '', // 粉丝勋章字体大小
                                fleetBadge: '',  // 舰队徽章
                                messageData: '',  // 消息数据
                                messageTextSize: '', //
                                sendTime: '00:00',  // 发送时间
                                timeTextSize: '',
                                isAdmin: false,  // 是否管理员
                                isFanGroup: false, // 是否有粉丝勋章或者是否有本直播间的粉丝勋章
                                lineBreakDisplay: false,
                                isTimestampDisplay: false,

                                ...data
                            };

                            const MainMessageWebPageElement = this.createTextMessageTemplate().cloneNode(true);
                            MainMessageWebPageElement.setAttribute('author-type', this.TextMessageData.identityTitle);
                            if (this.TextMessageData.isAdmin) MainMessageWebPageElement.setAttribute('is-admin', this.TextMessageData.isAdmin);
                            if (this.TextMessageData.isFanGroup) MainMessageWebPageElement.setAttribute('is-fan-group', this.TextMessageData.isFanGroup);
                            MainMessageWebPageElement.setAttribute('medal-level', this.TextMessageData.fanMedalLevel);
                            MainMessageWebPageElement.setAttribute('privilegetype', this.TextMessageData.privilegeLevel);
                            MainMessageWebPageElement.style.position = 'relative';
                            MainMessageWebPageElement.style.setProperty('font-size', `${this.TextMessageData.messageTextSize}px`);  // 字体大小
                            MainMessageWebPageElement.style.padding = '4px 24px';  // 上下间距 左右间距
                            MainMessageWebPageElement.style.display = 'flex';
                            MainMessageWebPageElement.style.setProperty('flex-direction', 'row');
                            MainMessageWebPageElement.style.setProperty('align-items', 'flex-start');

                            const cardElement = MainMessageWebPageElement.querySelector('#card');
                            cardElement.style.display = 'flex';
                            cardElement.style.setProperty('flex-direction', 'row', 'important');
                            cardElement.style.setProperty('align-items', 'flex-start');
                            cardElement.style.setProperty('width', '100%');

                            // 头像父元素
                            const authorPhotoElement = MainMessageWebPageElement.querySelector('#author-photo');
                            authorPhotoElement.height = `${this.TextMessageData.facePictureY}`;
                            authorPhotoElement.width = `${this.TextMessageData.facePictureX}`;
                            authorPhotoElement.style.setProperty('background-color', 'transparent');
                            authorPhotoElement.style.setProperty('overflow', 'visible');

                            // 头像
                            const imgElement = MainMessageWebPageElement.querySelector('#img');
                            imgElement.height = `${this.TextMessageData.facePictureY}`;
                            imgElement.width = `${this.TextMessageData.facePictureX}`;
                            imgElement.src = `${this.TextMessageData.facePicture}`;
                            imgElement.alt = `${this.TextMessageData.uId}`;
                            imgElement.style.setProperty('background-color', 'transparent');

                            if (this.TextMessageData.lineBreakDisplay) {
                                const contentElement = MainMessageWebPageElement.querySelector('#content');
                                contentElement.style.display = 'flex';
                                contentElement.style.setProperty('flex-direction', 'column');
                                contentElement.style.setProperty('align-items', 'flex-start');
                            }

                            // 时间戳
                            const timestamp = MainMessageWebPageElement.querySelector('#timestamp');
                            timestamp.textContent = data.sendTime || '00:00';
                            timestamp.style.setProperty('font-size', `${this.TextMessageData.timeTextSize}px`);  // 字体大小
                            if (this.TextMessageData.isTimestampDisplay) {
                                timestamp.style.display = "inline";
                            } else {
                                timestamp.style.display = "none";
                            }

                            const authorNameElement = MainMessageWebPageElement.querySelector('#author-name');
                            authorNameElement.setAttribute('type', this.TextMessageData.identityTitle);

                            // 用户名称
                            const authorNameText = MainMessageWebPageElement.querySelector('#author-name-text');
                            authorNameText.textContent = data.uName || '用户';

                            const imgMsg = MainMessageWebPageElement.querySelector('#image-and-message');
                            imgMsg.style.width = 'auto';
                            imgMsg.style.height = 'auto';


                            const repeatedElement = MainMessageWebPageElement.querySelector('.el-badge.style-scope.yt-live-chat-text-message-renderer');
                            repeatedElement.style.setProperty('--repeated-mark-color', 'hsl(210, 100%, 62.5%)');
                            repeatedElement.style.display = 'none';

                            // 消息内容
                            const messageContent = MainMessageWebPageElement.querySelector('#message');
                            this.buildMessageContent(messageContent, data.messageData);

                            // 徽章
                            this.updateBadges(MainMessageWebPageElement, this.TextMessageData);

                            return MainMessageWebPageElement;
                        }

                        // 创建付费消息
                        createPaidMessage(data) {
                            // 先初始化默认图片配置
                            this.paidMessageData = {
                                uName: '', // 昵称
                                uId: '',
                                facePicture: 'https://static.hdslb.com/images/member/noface.gif', // 头像位置
                                facePictureX: '40',  // 头像宽度px
                                facePictureY: '40',  // 头像高度px
                                sendTime: '00:00', // 时间
                                price: '0', // 显示金额（元）
                                priceLevel: '0',  // 金额等级
                                messagePrimaryColor: 'rgba(29,233,182,1)', // 文字区域颜色
                                messageSecondaryColor: 'rgba(0,191,165,1)', // 头像昵称金额区域颜色
                                messageData: '', // 文字内容
                                showOnlyHeader: false, // 是否不显示文字区域

                                ...data
                            };

                            const PaidMessageWebPageElement = this.createPaidMessageTemplate().cloneNode(true);
                            PaidMessageWebPageElement.setAttribute('price', data.price);
                            PaidMessageWebPageElement.setAttribute('price-level', data.priceLevel);
                            PaidMessageWebPageElement.style.setProperty('--yt-live-chat-paid-message-primary-color', this.paidMessageData.messagePrimaryColor);
                            PaidMessageWebPageElement.style.setProperty('--yt-live-chat-paid-message-secondary-color', this.paidMessageData.messageSecondaryColor);
                            if (this.paidMessageData.showOnlyHeader) PaidMessageWebPageElement.setAttribute('show-only-header', true);

                            const authorPhotoElement = PaidMessageWebPageElement.querySelector('#author-photo');
                            authorPhotoElement.height = this.paidMessageData.facePictureY;
                            authorPhotoElement.width = this.paidMessageData.facePictureX;
                            authorPhotoElement.loaded = "";
                            authorPhotoElement.style.setProperty('background-color', 'transparent');

                            const img = PaidMessageWebPageElement.querySelector('#img');
                            img.height = "40";
                            img.width = "40";
                            img.alt = this.paidMessageData.uId
                            img.src = this.paidMessageData.facePicture

                            const authorName = PaidMessageWebPageElement.querySelector('#author-name');
                            if (authorName) authorName.textContent = this.paidMessageData.uName;

                            const purchaseAmount = PaidMessageWebPageElement.querySelector('#purchase-amount');
                            if (purchaseAmount) purchaseAmount.textContent = `CN¥${this.paidMessageData.price}`;

                            const timestamp = PaidMessageWebPageElement.querySelector('#timestamp');
                            if (timestamp) timestamp.textContent = this.paidMessageData.sendTime || '00:00';

                            const messageContent = PaidMessageWebPageElement.querySelector('#message');
                            if (messageContent) messageContent.textContent = this.paidMessageData.messageData;

                            const contentContent = PaidMessageWebPageElement.querySelector('#content');
                            if (this.paidMessageData.showOnlyHeader) {
                                if (contentContent) contentContent.style.visibility = 'hidden';
                                if (contentContent) contentContent.style.display = 'none';
                                if (contentContent) contentContent.style.padding = '0';
                            };
                            return PaidMessageWebPageElement;
                        }

                        // 创建会员加入消息
                        createMembershipMessage(data) {
                            // 先初始化默认图片配置
                            this.membershipMessageData = {
                                uName: '', // 昵称
                                uId: '', // id
                                facePicture: 'https://static.hdslb.com/images/member/noface.gif',  // 头像
                                facePictureX: '40',  // 头像宽度px
                                facePictureY: '40',  // 头像高度px
                                sendTime: '00:00', // 时间
                                messageData: '', // 文字内容
                                fleetBadge: '',  // 舰队徽章
                                membershipHeaderColor: "#820f9d",  // 背景颜色
                                identityTitle: '', // 身份头衔：管理员 moderator，船员 member，主播 owner，普通为空
                                privilegeLevel: '0', // 特权级别 1,2,3,0
                                fleetTitle: '',  // 舰队称号

                                ...data
                            };

                            const membershipMessageWebPageElement = this.createMembershipMessageTemplate().cloneNode(true);
                            membershipMessageWebPageElement.setAttribute('privilegetype', this.membershipMessageData.privilegeLevel || '0');
                            membershipMessageWebPageElement.setAttribute('show-only-header', "");
                            membershipMessageWebPageElement.style.setProperty('--yt-live-chat-sponsor-color', this.membershipMessageData.membershipHeaderColor);

                            const card = membershipMessageWebPageElement.querySelector('#card');
                            card.style.setProperty('background-color', this.membershipMessageData.membershipCardColor);

                            const authorPhoto = membershipMessageWebPageElement.querySelector('#author-photo');
                            authorPhoto.height = this.membershipMessageData.facePictureY;
                            authorPhoto.width = this.membershipMessageData.facePictureX;
                            authorPhoto.style.setProperty('background-color', 'transparent');
                            authorPhoto.loaded = '';

                            const img = membershipMessageWebPageElement.querySelector('#img');
                            img.height = this.membershipMessageData.facePictureY;
                            img.width = this.membershipMessageData.facePictureX;
                            img.alt = this.membershipMessageData.uId;
                            img.src = this.membershipMessageData.facePicture;

                            const authorName = membershipMessageWebPageElement.querySelector('#author-name');
                            if (authorName) authorName.textContent = this.membershipMessageData.uName;

                            const headerSubtext = membershipMessageWebPageElement.querySelector('#header-subtext');
                            if (headerSubtext) headerSubtext.textContent = this.membershipMessageData.messageData || '新会员';

                            const timestamp = membershipMessageWebPageElement.querySelector('#timestamp');
                            if (timestamp) timestamp.textContent = this.membershipMessageData.sendTime || '00:00';

                            this.updateBadges(membershipMessageWebPageElement, this.membershipMessageData);

                            return membershipMessageWebPageElement;
                        }
                        //-----------------//
                        // 构建消息内容（支持文本和表情）
                        buildMessageContent(container, content) {
                            container.innerHTML = '';

                            if (typeof content === 'string') {
                                container.textContent = content;
                            } else if (Array.isArray(content)) {
                                content.forEach(item => {
                                    if (item.type === 'text') {
                                        const span = document.createElement('span');
                                        span.textContent = item.text;
                                        if (item.color !== '') span.style.setProperty('color', item.color, 'important');
                                        if (item.shadow !== '') span.style.setProperty('text-shadow', `${item.shadow}`);
                                        container.appendChild(span);
                                    } else if (item.type === 'emoji') {
                                        const img = document.createElement('img');
                                        img.className = 'emoji yt-formatted-string style-scope yt-live-chat-text-message-renderer';
                                        img.alt = item.alt;
                                        img.src = item.src;
                                        img.width = item.width || 59;
                                        img.height = item.height || 59;
                                        container.appendChild(img);
                                    } else if (item.type === 'image') {
                                        const div = document.createElement('div');
                                        div.className = 'el-image content-img';
                                        div.style.width = item.width || '120px';
                                        console.log('大表情宽度:', parseInt(div.style.width));
                                        div.style.height = "auto"; // `${parseInt(item.height) * parseInt(div.style.width) / parseInt(item.width)}px`;
                                        console.log('大表情高度:', div.style.height);
                                        const img = document.createElement('img');
                                        img.className = 'el-image__inner';
                                        img.src = item.src;
                                        img.alt = item.alt;
                                        div.appendChild(img);
                                        container.appendChild(div);
                                    }
                                });
                            }
                        }
                        //-----------------//
                        // 更新用户徽章
                        updateBadges(element, data) {
                            const medalContainer = element.querySelector('#chat-medal');
                            if (!medalContainer) {
                            } else {
                                medalContainer.style.setProperty('font-size', `${data.fanMedalTextSize}px`);  // 字体大小
                                medalContainer.innerHTML = '';
                            }

                            // 粉丝徽章
                            if (data.isFanGroup) {
                                const badge = this.createMedal();
                                badge.setAttribute('is-fan-group', `${data.isFanGroup}`);
                                badge.setAttribute('medal-name', `${data.fanMedalName}`);
                                badge.setAttribute('medal-level', `${data.fanMedalLevel}`);
                                badge.style.setProperty('--yt-live-chat-medal-background-color', `linear-gradient(to right, ${data.fanMedalColorStart}, ${data.fanMedalColorEnd})`);
                                badge.style.setProperty('--yt-live-chat-medal-border-color', data.fanMedalColorBorder);
                                badge.style.setProperty('--yt-live-chat-medal-text-color', data.fanMedalColorLevel); // 粉丝勋章等级颜色
                                badge.style.margin = '0 0 0 4px'; // 上间隔 右间隔 下间隔 左间隔
                                badge.style.setProperty('text-shadow', '0px 0px 0px #000000'); // 水平阴影的位置 垂直阴影的位置 模糊的距离 阴影的颜色.
                                badge.style.display = 'inline-block';

                                const medalCard = badge.querySelector('#medal-card');
                                medalCard.style.position = 'relative';
                                medalCard.style.width = 'max-content';
                                medalCard.style.background = 'var(--yt-live-chat-medal-background-color,#222)';
                                medalCard.style.border = 'var(--yt-live-chat-medal-border-color,#222) solid 2px';
                                medalCard.style.setProperty('border-radius', '4px');
                                medalCard.style.setProperty('display', 'flex');
                                medalCard.style.setProperty('-ms-flex-direction', 'row');
                                medalCard.style.setProperty('-webkit-flex-direction', 'row');
                                medalCard.style.setProperty('flex-direction', 'row');
                                medalCard.style.setProperty('-ms-flex-align', 'center');
                                medalCard.style.setProperty('-webkit-align-items', 'center');
                                medalCard.style.setProperty('align-items', 'center');
                                medalCard.style.setProperty('overflow', 'hidden');

                                const clsMedalRenderer = badge.querySelector('.yt-live-chat-author-medal-renderer');
                                clsMedalRenderer.style.setProperty('font-size', `${data.timeTextSize}px`);
                                clsMedalRenderer.style.setProperty('line-height', '14px');

                                const medalName = badge.querySelector('#medal-name');
                                medalName.style.setProperty('text-shadow', 'none');
                                medalName.style.padding = '2px 4px';  // 上下间距 左右间距
                                medalName.style.color = data.fanMedalColorText;
                                medalName.textContent = data.fanMedalName;

                                const medalLevel = badge.querySelector('#medal-level');
                                medalLevel.style.padding = '2px 4px';  // 上下间距 左右间距
                                medalLevel.style.setProperty('font-weight', '700');
                                medalLevel.style.setProperty('text-shadow', 'none');
                                medalLevel.style.setProperty('text-align', 'center');
                                medalLevel.style.setProperty('background-color', '#FFFFFF');
                                medalLevel.style.color = 'var(--yt-live-chat-medal-text-color,#222)';
                                medalLevel.style.setProperty('border-top-right-radius', '2px');
                                medalLevel.style.setProperty('border-bottom-right-radius', '2px');
                                medalLevel.textContent = data.fanMedalLevel;

                                medalContainer.appendChild(badge);
                            }

                            const badgesContainer = element.querySelector('#chat-badges');
                            if (!badgesContainer) {
                            } else {
                                badgesContainer.innerHTML = '';
                            }

                            // 舰长徽章
                            if (data.privilegeLevel && data.privilegeLevel !== '0') {
                                const badge = this.createMemberBadge();
                                const img = badge.querySelector('img');
                                img.alt = data.fleetTitle;
                                img.src = data.fleetBadge;
                                badgesContainer.appendChild(badge);
                            }

                            // 房管徽章
                            if (data.isAdmin) {
                                const badge = this.createModeratorBadge();
                                badgesContainer.appendChild(badge);
                            }
                        }

                        // 创建粉丝勋章
                        createMedal() {
                            // 创建粉丝勋章
                            const badge = document.createElement('yt-live-chat-author-medal-renderer');
                            badge.className = 'style-scope yt-live-chat-author-chip';

                            badge.innerHTML = `
                                <div class="style-scope yt-live-chat-author-medal-renderer" id="medal-card">
                                    <div class="style-scope yt-live-chat-author-medal-renderer" id="medal-name">
                                        <!-- 粉丝勋章名称 -->
                                    </div>
                                    <div class="style-scope yt-live-chat-author-medal-renderer" id="medal-level" >
                                        <!-- 粉丝勋章等级 -->
                                    </div>
                                </div>
                            `;
                            return badge;
                        }
                        // 创建舰长徽章
                        createMemberBadge() {
                            // 创建舰长徽章
                            const badge = document.createElement('yt-live-chat-author-badge-renderer');
                            badge.className = 'style-scope yt-live-chat-author-chip';
                            badge.setAttribute('type', 'member');

                            badge.innerHTML = `
                                <div class="el-tooltip style-scope yt-live-chat-author-badge-renderer" id="image" tabindex="0">
                                    <img class="style-scope yt-live-chat-author-badge-renderer">
                                </div>
                            `;

                            return badge;
                        }
                        // 创建房管徽章SVG
                        createModeratorBadge() {
                            // 创建房管徽章SVG
                            const badge = document.createElement('yt-live-chat-author-badge-renderer');
                            badge.className = 'style-scope yt-live-chat-author-chip';
                            badge.setAttribute('type', 'moderator');

                            // SVG代码
                            badge.innerHTML = `
                                <div class="el-tooltip style-scope yt-live-chat-author-badge-renderer" id="image" tabindex="0">
                                    <yt-icon class="style-scope yt-live-chat-author-badge-renderer">
                                        <svg class="style-scope yt-icon" focusable="false" preserveAspectRatio="xMidYMid meet" style="pointer-events: none; display: block; width: 100%; height: 100%;" viewBox="0 0 16 16">
                                            <g class="style-scope yt-icon">
                                                <path class="style-scope yt-icon" d="M9.64589146,7.05569719 C9.83346524,6.562372 9.93617022,6.02722257 9.93617022,5.46808511 C9.93617022,3.00042984 7.93574038,1 5.46808511,1 C4.90894765,1 4.37379823,1.10270499 3.88047304,1.29027875 L6.95744681,4.36725249 L4.36725255,6.95744681 L1.29027875,3.88047305 C1.10270498,4.37379824 1,4.90894766 1,5.46808511 C1,7.93574038 3.00042984,9.93617022 5.46808511,9.93617022 C6.02722256,9.93617022 6.56237198,9.83346524 7.05569716,9.64589147 L12.4098057,15 L15,12.4098057 L9.64589146,7.05569719 Z"></path>
                                            </g>
                                        </svg>
                                    </yt-icon>
                                </div>
                            `;

                            return badge;
                        }

                        //-----------------//
                        // 模板创建方法
                        createTextMessageTemplate() {
                            const template = document.createElement('yt-live-chat-text-message-renderer');

                            // 这里应该包含完整的HTML结构，简化示例
                            template.innerHTML = `
                                <div class="style-scope yt-live-chat-text-message-renderer" id="card">
                                    <div id="author-border" style="display: none;"></div>
                                     <yt-img-shadow class="no-transition style-scope yt-live-chat-text-message-renderer" id="author-photo" loaded="">
                                        <!--用户头像-->
                                        <img alt="" class="style-scope yt-img-shadow" id="img">
                                    </yt-img-shadow>
                                    <div class="style-scope yt-live-chat-text-message-renderer" id="content">
                                        <yt-live-chat-author-chip class="style-scope yt-live-chat-text-message-renderer" style="vertical-align: top;">
                                            <span class="style-scope yt-live-chat-text-message-renderer" id="timestamp">
                                                <!--发送时间-->
                                            </span>
                                            <span class="style-scope yt-live-chat-author-chip" dir="auto" id="author-name">
                                                <span id="author-name-text">
                                                    <!--用户昵称-->
                                                </span>
                                                <span class="style-scope yt-live-chat-author-chip" id="chip-badges"></span>
                                            </span>
                                            <span class="style-scope yt-live-chat-author-chip" id="chat-medal">
                                                <!--粉丝徽章-->
                                            </span>
                                            <span class="style-scope yt-live-chat-author-chip" id="chat-badges">
                                                <!--舰长徽章-->
                                                <!--房管徽章-->
                                            </span>
                                        </yt-live-chat-author-chip>
                                        <span class="style-scope yt-live-chat-text-message-renderer" id="image-and-message">
                                            <span id="message" style="vertical-align: bottom;">
                                                <!--弹幕消息-->
                                            </span>
                                            <div class="el-badge style-scope yt-live-chat-text-message-renderer">
                                                <sup class="el-badge__content"></sup>
                                            </div>
                                        </span>
                                        <div id="content-plus" style="display: none;"></div>
                                    </div>
                                    <div class="joi-style" id="paw" style="display: none;"></div>
                                    <div class="joi-style" id="star" style="display: none;"></div>
                                </div>
                            `;

                            return template;
                        }
                        // 付费消息的HTML结构
                        createPaidMessageTemplate() {
                            const template = document.createElement('yt-live-chat-paid-message-renderer');
                            template.className = 'style-scope yt-live-chat-item-list-renderer style-scope yt-live-chat-item-list-renderer';

                            // 付费消息的HTML结构
                            template.innerHTML = `
                                <div class="style-scope yt-live-chat-paid-message-renderer" id="card">
                                    <div class="style-scope yt-live-chat-paid-message-renderer" id="header">
                                        <yt-img-shadow class="no-transition style-scope yt-live-chat-paid-message-renderer" id="author-photo">
                                            <img class="style-scope yt-img-shadow" id="img">
                                        </yt-img-shadow>
                                        <div class="style-scope yt-live-chat-paid-message-renderer" id="header-content">
                                            <div class="style-scope yt-live-chat-paid-message-renderer" id="header-content-primary-column">
                                                <div class="style-scope yt-live-chat-paid-message-renderer" id="author-name"></div>
                                                <div class="style-scope yt-live-chat-paid-message-renderer" id="purchase-amount"></div>
                                            </div>
                                            <span class="style-scope yt-live-chat-paid-message-renderer" id="timestamp"></span>
                                        </div>
                                    </div>
                                    <div class="style-scope yt-live-chat-paid-message-renderer" id="content">
                                        <div class="style-scope yt-live-chat-paid-message-renderer" dir="auto" id="message"></div>
                                    </div>
                                </div>
                            `;

                            return template;
                        }
                        // 会员消息的HTML结构
                        createMembershipMessageTemplate() {
                            const template = document.createElement('yt-live-chat-membership-item-renderer');
                            template.className = 'style-scope yt-live-chat-item-list-renderer style-scope yt-live-chat-item-list-renderer';

                            // 会员消息的HTML结构
                            template.innerHTML = `
                                <div class="style-scope yt-live-chat-membership-item-renderer" id="card">
                                    <div class="style-scope yt-live-chat-membership-item-renderer" id="header">
                                        <div id="author-border" style="display: none;"></div>
                                        <yt-img-shadow class="no-transition style-scope yt-live-chat-membership-item-renderer" id="author-photo">
                                            <img id="img" class="style-scope yt-img-shadow">
                                        </yt-img-shadow>
                                        <div class="style-scope yt-live-chat-membership-item-renderer" id="header-content">
                                            <div class="style-scope yt-live-chat-membership-item-renderer" id="header-content-primary-column">
                                                <div class="style-scope yt-live-chat-membership-item-renderer" id="header-content-inner-column">
                                                    <yt-live-chat-author-chip class="style-scope yt-live-chat-membership-item-renderer">
                                                        <span class="member style-scope yt-live-chat-author-chip" dir="auto" id="author-name">
                                                            <!--用户昵称-->
                                                            <span id="chip-badges" class="style-scope yt-live-chat-author-chip"></span>
                                                        </span>
                                                        <span class="style-scope yt-live-chat-author-chip" id="chat-badges">
                                                            <!--舰长徽章-->
                                                            <!--房管徽章-->
                                                        </span>
                                                    </yt-live-chat-author-chip>
                                                </div>
                                                <div class="style-scope yt-live-chat-membership-item-renderer" id="header-subtext">
                                                    <!--内容-->
                                                </div>
                                            </div>
                                            <div class="style-scope yt-live-chat-membership-item-renderer" id="timestamp">
                                                <!--时间-->
                                            </div>
                                        </div>
                                    </div>
                                </div>
                            `;

                            return template;
                        }

                        getCount() {
                            return this.TextMessages.size;
                        }
                    }

                    const chatBuilder = new YouTubeChatMessageBuilder();

                    class DanmuWebSocketClient {
                        constructor() {
                            this.socket = null;
                            this.reconnectAttempts = 0;
                            this.maxReconnectAttempts = 10;
                            this.reconnectInterval = 3000; // 3秒
                            this.reconnectTimer = null;
                            this.maxMessages = 200; // 默认最大保留消息数

                            // 页面加载后自动连接
                            setTimeout(() => {
                                this.connect();
                            }, 1000);
                        }

                        // 添加清理函数
                        cleanupOldMessages(maxCount = null) {
                            if (maxCount !== null) {
                                this.maxMessages = maxCount;
                            }

                            const currentMessageCount = itemContainer.children.length;

                            if (currentMessageCount > this.maxMessages) {
                                const messagesToRemove = currentMessageCount - this.maxMessages;

                                // 移除最旧的消息（前面的消息）
                                for (let i = 0; i < messagesToRemove; i++) {
                                    if (itemContainer.firstChild) {
                                        itemContainer.removeChild(itemContainer.firstChild);
                                    }
                                }

                                console.log(`清理了 ${messagesToRemove} 条旧消息，当前保留 ${this.maxMessages} 条消息`);
                            }
                        }

                        connect() {
                            try {
                                // 如果已有连接，先关闭
                                if (this.socket) {
                                    this.socket.close();
                                }

                                this.socket = new WebSocket('ws://localhost:"""
        html_content += widget.TextBox.danmuWssProt.Text
        html_content += r"""');

                                this.socket.onopen = () => {
                                    this.reconnectAttempts = 0;
                                    this.addDanmuMessage({
                                        type: 'system',
                                        messageData: '成功连接到弹幕服务器',
                                        timestamp: Date.now() / 1000
                                    });
                                };

                                this.socket.onmessage = (event) => {
                                    try {
                                        const data = JSON.parse(event.data);
                                        this.handleMessage(data);
                                    } catch (error) {
                                        console.error('解析消息错误:', error);
                                        this.addDanmuMessage({
                                            type: 'system',
                                            messageData: '解析消息错误',
                                            timestamp: Date.now() / 1000
                                        });
                                    }
                                };

                                this.socket.onclose = (event) => {
                                    console.log('WebSocket连接关闭:', event);
                                    this.addDanmuMessage({
                                        type: 'system',
                                        messageData: `连接已断开 (代码: ${event.code})`,
                                        timestamp: Date.now() / 1000
                                    });
                                    this.handleReconnect();
                                };

                                this.socket.onerror = (error) => {
                                    console.error('WebSocket错误:', error);
                                    this.addDanmuMessage({
                                        type: 'system',
                                        messageData: '连接错误',
                                        timestamp: Date.now() / 1000
                                    });
                                };

                            } catch (error) {
                                console.error('创建连接错误:', error);
                                this.addDanmuMessage({
                                    type: 'system',
                                    messageData: '创建连接错误',
                                    timestamp: Date.now() / 1000
                                });
                                this.handleReconnect();
                            }
                        }

                        handleReconnect() {
                            if (this.reconnectAttempts >= this.maxReconnectAttempts) {
                                this.addDanmuMessage({
                                    type: 'system',
                                    messageData: `连接失败，已尝试 ${this.reconnectAttempts} 次`,
                                    timestamp: Date.now() / 1000
                                });
                                return;
                            }

                            this.reconnectAttempts++;
                            const delay = Math.min(this.reconnectInterval * Math.pow(1.5, this.reconnectAttempts - 1), 60000); // 最大60秒

                            this.addDanmuMessage({
                                type: 'system',
                                messageData: `连接断开，${Math.round(delay/1000)}秒后尝试重连 (${this.reconnectAttempts}/${this.maxReconnectAttempts})`,
                                timestamp: Date.now() / 1000
                            });
                            clearTimeout(this.reconnectTimer);
                            this.reconnectTimer = setTimeout(() => {
                                this.connect();
                            }, delay);
                        }

                        handleMessage(data) {
                            // 根据消息类型处理
                            switch (data.type) {
                                case 'cleanup': // 添加清理消息类型
                                    this.cleanupOldMessages(data.maxCount);
                                    break;

                                case 'user_toast_v2':
                                    this.addMembershipMessage(data);
                                    break;

                                case 'gift':
                                case 'red_pocket_v2_start':
                                case 'red_pocket_v2':
                                case 'super_chat':
                                case 'super_chat_jpn':
                                    this.addGiftMessage(data);
                                    break;

                                case 'red_pocket_winners':
                                case 'live_start':
                                case 'interact':
                                case 'danmu':
                                case 'system':
                                    this.addDanmuMessage(data);
                                    // 每次添加新消息后检查是否超过限制
                                    if (itemContainer.children.length > this.maxMessages * 1.2) {
                                        this.cleanupOldMessages();
                                    }
                                    break;

                                default:
                                    console.log('未知消息类型:', data.type);
                            }
                        }

                        // 弹幕消息
                        addDanmuMessage(data) {
                            const time = new Date(data.timestamp * 1000).toLocaleTimeString();
                            let textMessage;

                            switch(data.type) {
                                case 'live_start':
                                case 'system':
                                    const sysMessageInfo = {
                                        uName: '系统消息',
                                        facePictureX: '40',  // 头像宽度px
                                        facePictureY: '40',  // 头像高度px
                                        identityTitle: 'moderator',
                                        privilegeLevel: '0',
                                        sendTime: time,
                                        messageData: data.messageData,
                                        isAdmin: true,
                                        lineBreakDisplay: true,
                                    }
                                    // 创建系统消息
                                    textMessage = chatBuilder.createTextMessage(sysMessageInfo);
                                    console.log('系统消息:', sysMessageInfo);
                                    break;
                                case 'red_pocket_winners':
                                case 'interact':
                                case 'danmu':
                                    const danmuMessageInfo = {
                                        uName: data.uName,
                                        facePicture: data.facePicture,
                                        facePictureX: data.facePictureX,
                                        facePictureY: data.facePictureY,
                                        uId: data.uId,
                                        identityTitle: data.identityTitle,
                                        privilegeLevel: data.privilegeLevel,
                                        fleetTitle: data.fleetTitle,
                                        fanMedalName: data.fanMedalName,
                                        fanMedalLevel: data.fanMedalLevel,
                                        fanMedalColorStart: data.fanMedalColorStart,
                                        fanMedalColorEnd: data.fanMedalColorEnd,
                                        fanMedalColorBorder: data.fanMedalColorBorder,
                                        fanMedalColorText: data.fanMedalColorText,
                                        fanMedalColorLevel: data.fanMedalColorLevel,
                                        fanMedalTextSize: data.fanMedalTextSize,
                                        fleetBadge: data.fleetBadge,
                                        messageData: data.messageData,
                                        messageTextSize: data.messageTextSize,
                                        sendTime: time,
                                        timeTextSize: data.timeTextSize,
                                        isAdmin: data.isAdmin,
                                        isFanGroup: data.isFanGroup,
                                        lineBreakDisplay: data.lineBreakDisplay,
                                        isTimestampDisplay: data.isTimestampDisplay,
                                    }
                                    // 创建普通消息
                                    textMessage = chatBuilder.createTextMessage(danmuMessageInfo);
                                    console.log('消息:', danmuMessageInfo);
                                    break;
                            }
                            itemContainer.appendChild(textMessage);
                            this.scrollToBottom();
                        }

                        // 礼物消息
                        addGiftMessage(data) {
                            const time = new Date(data.timestamp * 1000).toLocaleTimeString();

                            switch(data.type) {
                                case 'super_chat':
                                case 'super_chat_jpn':
                                case 'red_pocket_v2_start':
                                case 'red_pocket_v2':
                                case 'gift':
                                    if (!data.countdownDuration) {data.countdownDuration = 12000};
                                    const giftMessageInfo = {
                                        uName: data.uName, // 昵称
                                        uId: data.uId,
                                        facePicture: data.facePicture, // 头像位置
                                        facePictureX: data.facePictureX,  // 头像宽度px
                                        facePictureY: data.facePictureY,  // 头像高度px
                                        sendTime: time, // 时间
                                        price: data.price, // 显示金额（元）
                                        priceLevel: data.priceLevel,  // 金额等级
                                        messagePrimaryColor: data.messagePrimaryColor, // 文字区域颜色
                                        messageSecondaryColor: data.messageSecondaryColor, // 头像昵称金额区域颜色
                                        messageData: data.messageData, // 文字内容
                                        tickerMessage: `CN¥${data.price}`,
                                        showOnlyHeader: data.showOnlyHeader, // 是否不显示文字区域
                                        countdownDuration: data.countdownDuration, // 毫秒
                                    }
                                    console.log('礼物消息:', giftMessageInfo);
                                    // 创建付费消息
                                    itemContainer.appendChild(chatBuilder.createPaidMessage(giftMessageInfo));
                                    tickerContainer.appendChild(manager.createTicker(giftMessageInfo).getElement());
                                    if (itemContainer.children.length > this.maxMessages * 1.2) {
                                        this.cleanupOldMessages();
                                    }
                                    break;
                            }
                            this.scrollToBottom();
                        }

                        // 舰长消息
                        addMembershipMessage(data) {
                            const time = new Date(data.timestamp * 1000).toLocaleTimeString();
                            let membershipMessage

                            switch(data.type) {
                                case 'user_toast_v2':
                                    const membershipMessageInfo = {
                                        uName: data.uName,
                                        uId: data.uId,
                                        facePicture: data.facePicture,
                                        facePictureX: data.facePictureX,
                                        facePictureY: data.facePictureY,
                                        sendTime: time,
                                        messageData: data.messageData,
                                        fleetBadge: data.fleetBadge,
                                        membershipHeaderColor: data.membershipHeaderColor,
                                        identityTitle: data.identityTitle,
                                        privilegeLevel: data.privilegeLevel,
                                        fleetTitle: data.fleetTitle,
                                    }
                                    // 创建付费消息
                                    membershipMessage = chatBuilder.createMembershipMessage(membershipMessageInfo);
                                    console.log('舰长消息:', membershipMessageInfo);
                                    break;
                            }
                            if (membershipMessage) {
                                itemContainer.appendChild(membershipMessage);
                                if (itemContainer.children.length > this.maxMessages * 1.2) {
                                    this.cleanupOldMessages();
                                }
                            }
                            this.scrollToBottom();
                        }

                        scrollToBottom() {
                            scrollableContainer.scrollTop = scrollableContainer.scrollHeight;
                        }
                    }

                    // 初始化客户端
                    document.addEventListener('DOMContentLoaded', () => {
                        new DanmuWebSocketClient();
                    });
                </script>
            </body>
        </html>
        """
        danmu_html_path = Path(GlobalVariableOfData.scriptsDataDirpath) / "danmu.html"
        danmu_html_path.parent.mkdir(parents=True, exist_ok=True)
        with open(danmu_html_path, "w", encoding='UTF-8') as f:
            f.write(html_content)
        url = danmu_html_path.resolve().as_uri()
        width = 600
        height = 1080
        source_name = "bilibili弹幕"
        # 创建浏览器源（使用独立 obs_data_t，避免污染脚本自身的 script_settings）
        browser_source = obs.obs_source_create("browser_source", source_name, None, None)
        if not browser_source:
            log_save(obs.LOG_ERROR, "错误: 未创建浏览器源")
            return False
        GlobalVariableOfData.browserSource = browser_source
        browser_settings = obs.obs_data_create()
        try:
            obs.obs_data_set_string(browser_settings, "url", url)
            obs.obs_data_set_string(browser_settings, "css", widget.TextBox.danmuWebCss.Text)
            obs.obs_data_set_int(browser_settings, "width", width)
            obs.obs_data_set_int(browser_settings, "height", height)
            obs.obs_data_set_bool(browser_settings, "shutdown", False)  # 不关闭源
            obs.obs_data_set_bool(browser_settings, "restart_when_active", False)  # 激活时不重启
            obs.obs_source_update(browser_source, browser_settings)
        finally:
            obs.obs_data_release(browser_settings)
        log_save(obs.LOG_INFO, f"浏览器源配置完成 - URL: {url}, 尺寸: {width}x{height}")

        current_scene = obs.obs_frontend_get_current_scene()
        if not current_scene:
            log_save(obs.LOG_WARNING, "无法获取当前场景")
            obs.obs_source_release(browser_source)
            GlobalVariableOfData.browserSource = None
            return False
        try:
            scene = obs.obs_scene_from_source(current_scene)
            if scene:
                obs.obs_scene_add(scene, browser_source)
                log_save(obs.LOG_INFO, f"已将浏览器源 '{source_name}' 添加到当前场景")
            else:
                log_save(obs.LOG_WARNING, "无法获取场景对象")
                return False
        finally:
            obs.obs_source_release(browser_source)
            GlobalVariableOfData.browserSource = None
            obs.obs_source_release(current_scene)
        return True

    @staticmethod
    def button_function_start_danmu(*args):
        # 弹幕数据设置
        ButtonFunction.button_function_setting_danmu_data()
        # 弹幕样式设置
        ButtonFunction.button_function_apply_danmu_css(_refresh=False)
        # 弹幕转发服务端口
        if not ButtonFunction.button_function_confirm_danmu_wss_port(_refresh=False):
            return False
        # 确认直播间
        if not ButtonFunction.button_function_add_danmu_roomid(_refresh=False):
            return False
        # 启动弹幕服务（内部统一刷新弹幕控件 UI，避免重复刷新）
        ButtonFunction.button_function_start_danmu_forwarding_service()
        # 添加网页源
        ButtonFunction.button_function_add_danmu_browser()
        return True

    @staticmethod
    def button_function_stop_danmu_forwarding_service(*args):
        # 立即停止弹幕转发服务
        if GlobalVariableOfData.danmu_run_status in (1, 2) or GlobalVariableOfData.danmu_running:
            log_save(obs.LOG_INFO, "尝试立即关闭弹幕服务")
            ButtonFunction._stop_danmu_service_sync()
        else:
            log_save(obs.LOG_INFO, "弹幕服务关闭失败，弹幕服务未运行")

        ButtonFunction._refresh_ui({
            "danmu_props": {
                widget.DigitalDisplay.danmuNumCommentsClient.Name,
                widget.DigitalDisplay.danmuIntervalNumCommentsClient.Name,
                widget.TextBox.danmuWssProt.Name,
            }
        })
        return True

    @staticmethod
    def button_function_remove_danmu_browser(*args):
        # 移除浏览器源
        current_scene = obs.obs_frontend_get_current_scene()
        if not current_scene:
            log_save(obs.LOG_WARNING, "无法获取当前场景")
            return False
        try:
            scene = obs.obs_scene_from_source(current_scene)
            if scene:
                scene_items = obs.obs_scene_enum_items(scene)
                if scene_items:
                    try:
                        found = False
                        for item in scene_items:
                            source = obs.obs_sceneitem_get_source(item)
                            if source and obs.obs_source_get_id(source) == "browser_source":
                                source_name = obs.obs_source_get_name(source)
                                if source_name and "bilibili弹幕" in source_name:
                                    log_save(obs.LOG_INFO, f"从场景中移除浏览器源: {source_name}")
                                    obs.obs_sceneitem_remove(item)
                                    log_save(obs.LOG_INFO, f"已从场景中移除浏览器源: {source_name}")
                                    found = True
                                    break
                        if not found:
                            log_save(obs.LOG_INFO, "bilibili弹幕源未创建")
                    finally:
                        obs.sceneitem_list_release(scene_items)
            else:
                log_save(obs.LOG_WARNING, "无法获取场景对象")
        finally:
            obs.obs_source_release(current_scene)
        return True

    @staticmethod
    def button_function_stop_danmu(*args):
        # 停止弹幕转发
        ButtonFunction.button_function_stop_danmu_forwarding_service()
        # 移除浏览器源
        ButtonFunction.button_function_remove_danmu_browser()
        return True

    @staticmethod
    def button_function_merge_emoticons(*args):
        danmu_emoticons = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.ComboBox.danmuEmoticons.Name
        )
        if not danmu_emoticons:
            log_save(obs.LOG_WARNING, "当前未选择表情")
            return False
        try:
            emoji_text = json.loads(danmu_emoticons).get("emoji", "")
        except Exception as e:
            log_save(obs.LOG_WARNING, f"解析表情数据失败: {e}")
            return False
        if not emoji_text:
            return False
        send_danmu_t_source = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.TextBox.danmuSendText.Name
        )
        obs.obs_data_set_string(
            GlobalVariableOfData.script_settings,
            widget.TextBox.danmuSendText.Name,
            send_danmu_t_source + emoji_text
        )
        return True

    @staticmethod
    def button_function_danmu_send(*args):
        send_danmu_t_source = obs.obs_data_get_string(
            GlobalVariableOfData.script_settings, widget.TextBox.danmuSendText.Name
        )
        if not send_danmu_t_source or not send_danmu_t_source.strip():
            log_save(obs.LOG_WARNING, "弹幕发送内容为空")
            return False
        # 确认直播间
        if not ButtonFunction.button_function_add_danmu_roomid():
            return False
        w_s_a = get_w_s_a()
        if not w_s_a or not widget.ComboBox.danmuRoom.Value or not str(widget.ComboBox.danmuRoom.Value).isdigit():
            log_save(obs.LOG_ERROR, "未登录或弹幕直播间无效，无法发送弹幕")
            return False
        target_room_id = int(widget.ComboBox.danmuRoom.Value)

        send_danmu_ts = [seg for seg in send_danmu_t_source.splitlines() if seg]
        emoji_set = set(widget.ComboBox.danmuEmoticons.Dictionary.keys())

        def run():
            max_rate_retries = 5

            def fastout(send_danmaku_return, send_danmu_t):
                log_save(obs.LOG_INFO, f"{send_danmaku_return.get('error', '')}")
                retries = 0
                while send_danmaku_return.get("api_code") == 10030 and retries < max_rate_retries:
                    retries += 1
                    time.sleep(0.5)
                    log_save(obs.LOG_INFO, f"再次尝试发送 ({retries}/{max_rate_retries})")
                    send_danmaku_return = w_s_a.send_danmu(target_room_id, send_danmu_t)
                    if send_danmaku_return.get("success"):
                        log_save(obs.LOG_INFO, "发送成功")
                        return True
                    elif send_danmaku_return.get("api_code") == 1003212:
                        return lenout(send_danmaku_return, send_danmu_t)
                    elif send_danmaku_return.get("api_code") != 10030:
                        log_save(obs.LOG_INFO, f"{send_danmaku_return.get('message', '')}{send_danmaku_return.get('error', '')}")
                        return False
                if send_danmaku_return.get("api_code") == 10030:
                    log_save(obs.LOG_WARNING, f"弹幕发送频率限制，已达最大重试次数({max_rate_retries})")
                    return False
                return True

            def _send_chunk(chunk_text: str) -> bool:
                log_save(obs.LOG_INFO, f"发送：{chunk_text}")
                res = w_s_a.send_danmu(target_room_id, chunk_text)
                if res.get("success"):
                    log_save(obs.LOG_INFO, "发送成功")
                    return True
                if res.get("api_code") == 10030:
                    return fastout(res, chunk_text)
                log_save(obs.LOG_INFO, f"{res.get('message', '')}{res.get('error', '')}")
                return False

            def lenout(send_danmaku_return, send_danmu_t):
                log_save(obs.LOG_INFO, f"{send_danmaku_return.get('error', '')}")
                str_len_max = 40
                segments = [seg for seg in re.split(r'(\[.*?\])', send_danmu_t) if seg]
                processed_segments = []
                for seg in segments:
                    if seg.startswith("[") and seg.endswith("]") and len(seg) <= str_len_max:
                        processed_segments.append(seg)
                    else:
                        processed_segments.extend(list(seg))

                current_group = []
                current_length = 0
                for seg in processed_segments:
                    seg_length = 1 if seg in emoji_set else len(seg)
                    if current_length + seg_length <= str_len_max:
                        current_group.append(seg)
                        current_length += seg_length
                    else:
                        if current_group and not _send_chunk(''.join(current_group)):
                            return False
                        current_group = [seg]
                        current_length = seg_length
                if current_group and not _send_chunk(''.join(current_group)):
                    return False
                return True

            for send_danmu_t in send_danmu_ts:
                send_danmaku_return = w_s_a.send_danmu(target_room_id, send_danmu_t)
                log_save(obs.LOG_INFO, f"发送：{send_danmu_t}")
                if send_danmaku_return.get("success"):
                    log_save(obs.LOG_INFO, "发送成功")
                elif send_danmaku_return.get("api_code") == 10030:
                    if not fastout(send_danmaku_return, send_danmu_t):
                        return
                elif send_danmaku_return.get("api_code") == 1003212:
                    if not lenout(send_danmaku_return, send_danmu_t):
                        return
                else:
                    log_save(obs.LOG_INFO, f"{send_danmaku_return.get('message', '')}{send_danmaku_return.get('error', '')}")

        ds = threading.Thread(target=run, daemon=True)
        ds.start()
        obs.obs_data_set_string(GlobalVariableOfData.script_settings, widget.TextBox.danmuSendText.Name, "")
        return True

    @staticmethod
    def button_function_update_script_set(*args):
        widget.CheckBox.linkStreamLiveStart.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.linkStreamLiveStart.Name
        )
        widget.CheckBox.linkStreamLiveStop.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.linkStreamLiveStop.Name
        )
        widget.CheckBox.autoFillStreamServer.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.autoFillStreamServer.Name
        )
        widget.CheckBox.resetDanmuSource.Bool = obs.obs_data_get_bool(
            GlobalVariableOfData.script_settings, widget.CheckBox.resetDanmuSource.Name
        )
        setting = "/".join([
            "1" if widget.CheckBox.linkStreamLiveStart.Bool else "0",
            "1" if widget.CheckBox.linkStreamLiveStop.Bool else "0",
            "1" if widget.CheckBox.autoFillStreamServer.Bool else "0",
            "1" if widget.CheckBox.resetDanmuSource.Bool else "0",
        ])
        get_c_d_m().add_data("system", "scriptSetting", setting, 1)
        log_save(obs.LOG_INFO, f"脚本设置已更新：{setting}")
        clear_cache()
        return False

    @staticmethod
    def button_function_set_widget_visibility(*args):
        default_uid = get_b_u_c_m().get_default_user_id()
        if not default_uid:
            return False
        widget_visibility_dict_old = get_c_d_m().get_data(default_uid, "widgetVisibility")
        try:
            widget_visibility_old_dict = json.loads(widget_visibility_dict_old[0]) if widget_visibility_dict_old else {}
        except Exception:
            widget_visibility_old_dict = {}

        widget_visibility_dict = {}
        for w in widget.get_sorted_controls():
            if w.ControlType == "Group" and w.Type == obs.OBS_GROUP_CHECKABLE:
                widget_visibility_dict[w.GroupProps] = "1" if obs.obs_data_get_bool(
                    GlobalVariableOfData.script_settings, w.Name) else "0"
        get_c_d_m().add_data(default_uid, "widgetVisibility", json.dumps(widget_visibility_dict, ensure_ascii=False), 1)

        # 未曾保存过的分组默认可见 ("1")，确保首次取消勾选即可精确局部刷新
        updata_ps_list = [
            key for key, val in widget_visibility_dict.items()
            if str(val) != str(widget_visibility_old_dict.get(key, "1"))
        ]

        clear_cache()
        update_props = {
            ps: widget.props_Collection[ps]
            for ps in updata_ps_list
            if ps in widget.props_Collection
        }
        ButtonFunction._refresh_ui(update_props if update_props else widget.props_Collection)
        return True


# 创建控件表单
widget = Widget()

widget.widget_Group_dict = {
    "props": {
        "account": {
            "Name": "account_group",
            "Description": "账号",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "account_props",
            "ModifiedIs": True
        },
        "room": {
            "Name": "room_group",
            "Description": "直播间",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "room_props",
            "ModifiedIs": True
        },
        "booking": {
            "Name": "booking_group",
            "Description": "直播预约",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "booking_props",
            "ModifiedIs": True
        },
        "danmu": {
            "Name": "danmu_group",
            "Description": "弹幕",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "danmu_props",
            "ModifiedIs": True
        },
        "scriptSet": {
            "Name": "script_set_group",
            "Description": "脚本设置",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "script_set_props",
            "ModifiedIs": True
        },
    },
    "room_props": {
        "liveBroadcastCover": {
            "Name": "live_broadcast_cover_group",
            "Description": "直播封面",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "live_broadcast_cover_props",
            "ModifiedIs": True
        },
        "liveBroadcastTitle": {
            "Name": "live_broadcast_title_group",
            "Description": "直播标题",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "live_broadcast_title_props",
            "ModifiedIs": True
        },
        "liveBroadcastAnnouncement": {
            "Name": "live_broadcast_announcement_group",
            "Description": "直播公告",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "live_broadcast_announcement_props",
            "ModifiedIs": True
        },
        "liveStreamingSection": {
            "Name": "live_streaming_section_group",
            "Description": "直播分区",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "live_streaming_section_props",
            "ModifiedIs": True
        },
        "live": {
            "Name": "live_group",
            "Description": "直播",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "live_props",
            "ModifiedIs": True
        },
    },
    "booking_props": {
        "bookingSend": {
            "Name": "booking_send_group",
            "Description": "直播预约发送",
            "Type": obs.OBS_GROUP_NORMAL,
            "GroupProps": "booking_send_props",
            "ModifiedIs": False
        },
    },
    "danmu_props": {
        "danmuDisplayOptions": {
            "Name": "danmu_display_options_group",
            "Description": "显示选项",
            "Type": obs.OBS_GROUP_NORMAL,
            "GroupProps": "danmu_display_options_props",
            "ModifiedIs": False
        },
        "danmuOnOff": {
            "Name": "danmu_onoff_group",
            "Description": "on/off",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "danmu_onoff_props",
            "ModifiedIs": True
        },
        "danmuSend": {
            "Name": "danmu_send_group",
            "Description": "弹幕发送",
            "Type": obs.OBS_GROUP_CHECKABLE,
            "GroupProps": "danmu_send_props",
            "ModifiedIs": True
        },
    },
    "script_set_props": {
        "scriptLiveSet": {
            "Name": "script_live_set_group",
            "Description": "直播设置",
            "Type": obs.OBS_GROUP_NORMAL,
            "GroupProps": "script_live_set_props",
            "ModifiedIs": True
        },
        "scriptDanmuSet": {
            "Name": "script_danmu_set_group",
            "Description": "弹幕设置",
            "Type": obs.OBS_GROUP_NORMAL,
            "GroupProps": "script_danmu_set_props",
            "ModifiedIs": True
        },
    },
}

widget.widget_TextBox_dict = {
    "account_props": {
        "loginStatus": {
            "Name": "login_status_textBox",
            "Description": "登录状态",
            "Type": obs.OBS_TEXT_INFO,
            "ModifiedIs": True
        },
    },
    "room_props": {
        "roomStatus": {
            "Name": "room_status_textBox",
            "Description": "状态",
            "Type": obs.OBS_TEXT_INFO,
            "ModifiedIs": False
        },
    },
    "live_broadcast_announcement_props": {
        "roomNews": {
            "Name": "room_news_textBox",
            "Description": "公告",
            "Type": obs.OBS_TEXT_MULTILINE,
            "ModifiedIs": True
        },
    },
    "booking_send_props": {
        "liveBookingsTitle": {
            "Name": "live_bookings_title_textBox",
            "Description": "直播预约标题",
            "LongDescription": "直播预约标题",
            "Type": obs.OBS_TEXT_DEFAULT,
            "ModifiedIs": True
        },
    },
    "danmu_props": {
        "danmuWssProt": {
            "Name": "danmu_Web_socket_server_prot_textBox",
            "Description": "弹幕端口",
            "LongDescription": "弹幕服务端转发端口，如果冲突尽量更改，1024-49151之间",
            "Type": obs.OBS_TEXT_DEFAULT,
            "ModifiedIs": False
        },
        "danmuWebCss": {
            "Name": "danmu_Web_css_textBox",
            "Description": "弹幕样式",
            "LongDescription": "弹幕css",
            "Type": obs.OBS_TEXT_MULTILINE,
            "ModifiedIs": False
        },
    },
    "danmu_send_props": {
        "danmuSendText": {
            "Name": "danmu_send_text_textBox",
            "Description": "输入",
            "LongDescription": "弹幕发送文字",
            "Type": obs.OBS_TEXT_MULTILINE,
            "ModifiedIs": False
        },
    },
}

widget.widget_ComboBox_dict = {
    "account_props": {
        "uid": {
            "Name": "uid_comboBox",
            "Description": "用户",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
    },
    "live_broadcast_title_props": {
        "roomCommonTitles": {
            "Name": "room_Titles_comboBox",
            "Description": "标题",
            "Type": obs.OBS_COMBO_TYPE_EDITABLE,
            "ModifiedIs": True
        },
    },
    "live_streaming_section_props": {
        "roomCommonAreas": {
            "Name": "room_commonAreas_comboBox",
            "Description": "分区",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
        "roomParentArea": {
            "Name": "room_parentArea_comboBox",
            "Description": "一级",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
        "roomSubArea": {
            "Name": "room_subArea_comboBox",
            "Description": "二级",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
    },
    "live_props": {
        "liveStreamingPlatform": {
            "Name": "live_streaming_platform_comboBox",
            "Description": "平台",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
    },
    "booking_props": {
        "liveBookings": {
            "Name": "live_bookings_comboBox",
            "Description": "直播预约列表",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
    },
    "danmu_props": {
        "danmuRoom": {
            "Name": "danmu_room_comboBox",
            "Description": "直播间",
            "LongDescription": "发送和接收弹幕的直播间，输入房间号也可以添加",
            "Type": obs.OBS_COMBO_TYPE_EDITABLE,
            "ModifiedIs": True
        },
    },
    "danmu_send_props": {
        "danmuEmoticons": {
            "Name": "danmu_emoticons_comboBox",
            "Description": "表情",
            "Type": obs.OBS_COMBO_TYPE_LIST,
            "ModifiedIs": True
        },
    },
}

widget.widget_PathBox_dict = {
    "live_broadcast_cover_props": {
        "roomCover": {
            "Name": "room_cover_fileDialogBox",
            "Description": "封面",
            "Type": obs.OBS_PATH_FILE,
            "Filter": "图片(*.jpg *.jpeg *.png)",
            "StartPath": "",
            "ModifiedIs": False
        },
    },
}

widget.widget_DigitalDisplay_dict = {
    "booking_send_props": {
        "liveBookingsDay": {
            "Name": "live_bookings_day_digitalSlider",
            "Description": "预约天",
            "Type": "ThereIsASlider",
            "Suffix": "天",
            "ModifiedIs": True
        },
        "liveBookingsHour": {
            "Name": "live_bookings_hour_digitalSlider",
            "Description": "预约时",
            "Type": "ThereIsASlider",
            "Suffix": "时",
            "ModifiedIs": True
        },
        "liveBookingsMinute": {
            "Name": "live_bookings_minute_digitalSlider",
            "Description": "预约分",
            "Type": "ThereIsASlider",
            "Suffix": "分",
            "ModifiedIs": True
        },
    },
    "danmu_props": {
        "danmuNumCommentsClient": {
            "Name": "danmu_number_of_comments_client_digitalSlider",
            "Description": "弹幕客户端创建数",
            "Type": "ThereIsAUnSlider",
            "Suffix": "个",
            "ModifiedIs": True
        },
        "danmuIntervalNumCommentsClient": {
            "Name": "danmu_interval_number_of_comments_client_digitalSlider",
            "Description": "弹幕客户端创建间隔",
            "Type": "ThereIsAUnSlider",
            "Suffix": "毫秒",
            "ModifiedIs": True
        },
        "danmuNumCacheEntries": {
            "Name": "danmu_number_of_cache_entries_digitalSlider",
            "Description": "防重复的缓存条数",
            "Type": "ThereIsASlider",
            "Suffix": "条",
            "ModifiedIs": True
        },
        "danmuCacheDuration": {
            "Name": "danmu_cache_duration_digitalSlider",
            "Description": "防重复的缓存时长",
            "Type": "ThereIsASlider",
            "Suffix": "秒",
            "ModifiedIs": True
        },
        "danmuFacePictureSize": {
            "Name": "danmu_face_picture_size_digitalSlider",
            "Description": "头像大小",
            "Type": "ThereIsASlider",
            "Suffix": "px",
            "ModifiedIs": True
        },
        "danmuFanMedalTextSize": {
            "Name": "danmu_fan_medal_text_size_digitalSlider",
            "Description": "粉丝勋章文字大小",
            "Type": "ThereIsASlider",
            "Suffix": "px",
            "ModifiedIs": True
        },
        "danmuMessageTextSize": {
            "Name": "danmu_message_text_size_digitalSlider",
            "Description": "内容文字大小",
            "Type": "ThereIsASlider",
            "Suffix": "px",
            "ModifiedIs": True
        },
        "danmuTimeTextSize": {
            "Name": "danmu_time_text_size_digitalSlider",
            "Description": "时间文字大小",
            "Type": "ThereIsASlider",
            "Suffix": "px",
            "ModifiedIs": True
        },
    },
}

widget.widget_CheckBox_dict = {
    "booking_send_props": {
        "liveBookingsDynamic": {
            "Name": "live_bookings_dynamic_checkBox",
            "Description": "是否发直播预约动态",
            "ModifiedIs": True
        },
    },
    "danmu_display_options_props": {
        "enterRoomDisplay": {
            "Name": "enter_room_display_checkBox",
            "Description": "是否显示进房消息",
            "ModifiedIs": True
        },
        "medalDisplay": {
            "Name": "medal_display_checkBox",
            "Description": "是否显示粉丝徽章",
            "ModifiedIs": True
        },
        "medalOtherDisplay": {
            "Name": "medal_other_display_checkBox",
            "Description": "是否显示其他的粉丝徽章",
            "ModifiedIs": True
        },
        "medalUnLightDisplay": {
            "Name": "medal_un_light_display_checkBox",
            "Description": "是否显示未点亮的粉丝徽章",
            "ModifiedIs": True
        },
        "lineBreakDisplay": {
            "Name": "line_break_display_checkBox",
            "Description": "换行显示",
            "ModifiedIs": True
        },
        "tagAdministratorDisplay": {
            "Name": "tag_administrator_checkBox",
            "Description": "是否标记管理员，is_admin不受影响",
            "ModifiedIs": True
        },
        "timestampDisplay": {
            "Name": "timestamp_display_checkBox",
            "Description": "是否显示时间",
            "ModifiedIs": True
        },
    },
    "script_live_set_props": {
        "linkStreamLiveStart": {
            "Name": "link_stream_live_start_checkBox",
            "Description": "联动推流和开播",
            "ModifiedIs": True
        },
        "linkStreamLiveStop": {
            "Name": "link_stream_live_stop_checkBox",
            "Description": "联动推流和停播",
            "ModifiedIs": True
        },
        "autoFillStreamServer": {
            "Name": "auto_fill_stream_server_checkBox",
            "Description": "自动填写推流服务器",
            "ModifiedIs": True
        },
    },
    "script_danmu_set_props": {
        "resetDanmuSource": {
            "Name": "reset_danmu_source_checkBox",
            "Description": "每次重置弹幕源",
            "ModifiedIs": True
        },
    },
}

widget.widget_Button_dict = {
    "props": {
        "top": {
            "Name": "top_button",
            "Description": "Top",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": lambda ps, p: log_save(obs.LOG_INFO, f"【{'顶部'}】按钮被触发"),
            "ModifiedIs": True
        },
        "startScript": {
            "Name": "start_script_button",
            "Description": "启动脚本",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_script,
            "ModifiedIs": False
        },
        "setWidgetVisibility": {
            "Name": "set_widget_visibility_button",
            "Description": "设置控件组可见性",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_set_widget_visibility,
            "ModifiedIs": False
        },
        "bottom": {
            "Name": "bottom_button",
            "Description": "Bottom",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": lambda ps, p: log_save(obs.LOG_INFO, f"【{'底部'}】按钮被触发"),
            "ModifiedIs": True
        },
    },
    "account_props": {
        "login": {
            "Name": "login_button",
            "Description": "登录账号",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_login,
            "ModifiedIs": False
        },
        "accountListUpdate": {
            "Name": "account_list_update_button",
            "Description": "更新账号列表",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_update_account_list,
            "ModifiedIs": False
        },
        "qrAddAccount": {
            "Name": "qr_add_account_button",
            "Description": "二维码添加账户",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_qr_add_account,
            "ModifiedIs": False
        },
        "qrPictureDisplay": {
            "Name": "qr_picture_display_button",
            "Description": "显示二维码图片",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_show_qr_picture,
            "ModifiedIs": False
        },
        "accountDelete": {
            "Name": "account_delete_button",
            "Description": "删除账户",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_del_user,
            "ModifiedIs": False
        },
        "accountBackup": {
            "Name": "account_backup_button",
            "Description": "备份账户",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_backup_users,
            "ModifiedIs": False
        },
        "accountRestore": {
            "Name": "account_restore_button",
            "Description": "恢复账户",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_restore_user,
            "ModifiedIs": False
        },
        "logout": {
            "Name": "logout_button",
            "Description": "登出账号",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_logout,
            "ModifiedIs": False
        },
    },
    "room_props": {
        "roomOpened": {
            "Name": "room_opened_button",
            "Description": "开通直播间",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_opened_room,
            "ModifiedIs": False
        },
        "realNameAuthentication": {
            "Name": "real_name_authentication_button",
            "Description": "实名认证",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_real_name_authentication,
            "ModifiedIs": False
        },
        "bliveWebJump": {
            "Name": "blive_web_jump_button",
            "Description": "跳转直播间后台网页",
            "Type": obs.OBS_BUTTON_URL,
            "Callback": ButtonFunction.button_function_jump_blive_web,
            "Url": "https://link.bilibili.com/p/center/index#/my-room/start-live",
            "ModifiedIs": False
        },
    },
    "live_broadcast_cover_props": {
        "roomCoverView": {
            "Name": "room_cover_view_button",
            "Description": "查看直播间封面",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_check_room_cover,
            "ModifiedIs": False
        },
        "roomCoverUpdate": {
            "Name": "room_cover_update_button",
            "Description": "上传直播间封面",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_update_room_cover,
            "ModifiedIs": False
        },
    },
    "live_broadcast_title_props": {
        "roomTitleChange": {
            "Name": "room_title_change_button",
            "Description": "更改直播间标题",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_change_live_room_title,
            "ModifiedIs": False
        },
    },
    "live_broadcast_announcement_props": {
        "roomNewsChange": {
            "Name": "room_news_change_button",
            "Description": "更改直播间公告",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_change_live_room_news,
            "ModifiedIs": False
        },
    },
    "live_streaming_section_props": {
        "roomCommonAreasTrue": {
            "Name": "room_commonAreas_true_button",
            "Description": "确认分区",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_true_live_room_common_area,
            "ModifiedIs": False
        },
        "roomParentAreaTrue": {
            "Name": "room_parentArea_true_button",
            "Description": "确认一级分区",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_parent_area,
            "ModifiedIs": False
        },
        "roomSubAreaTrue": {
            "Name": "room_subArea_true_button",
            "Description": "「确认分区」",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_sub_area,
            "ModifiedIs": False
        },
    },
    "live_props": {
        "liveFaceAuth": {
            "Name": "live_face_auth_button",
            "Description": "人脸认证",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_face_auth,
            "ModifiedIs": False
        },
        "liveStart": {
            "Name": "live_start_button",
            "Description": "开始直播并复制推流码",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_live,
            "ModifiedIs": False
        },
        "liveRtmpAddressCopy": {
            "Name": "live_rtmp_address_copy_button",
            "Description": "复制直播服务器",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_rtmp_address_copy,
            "ModifiedIs": False
        },
        "liveRtmpCodeCopy": {
            "Name": "live_rtmp_code_copy_button",
            "Description": "复制直播推流码",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_rtmp_stream_code_copy,
            "ModifiedIs": False
        },
        "liveStop": {
            "Name": "live_stop_button",
            "Description": "结束直播",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_stop_live,
            "ModifiedIs": False
        },
    },
    "booking_props": {
        "liveBookingsCancel": {
            "Name": "live_bookings_cancel_button",
            "Description": "取消直播预约",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_cancel_live_appointment,
            "ModifiedIs": False
        },
    },
    "booking_send_props": {
        "liveBookingsDayTrue": {
            "Name": "live_bookings_day_true_button",
            "Description": "确认预约天",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_true_live_appointment_day,
            "ModifiedIs": False
        },
        "liveBookingsHourTrue": {
            "Name": "live_bookings_hour_true_button",
            "Description": "确认预约时",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": lambda ps, p: log_save(obs.LOG_INFO, f"【{'确认预约时'}】按钮被触发"),
            "ModifiedIs": False
        },
        "liveBookingsMinuteTrue": {
            "Name": "live_bookings_minute_true_button",
            "Description": "确认预约分",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": lambda ps, p: log_save(obs.LOG_INFO, f"【{'确认预约分'}】按钮被触发"),
            "ModifiedIs": False
        },
        "liveBookingsCreate": {
            "Name": "live_bookings_create_button",
            "Description": "发布直播预约",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_creat_live_appointment,
            "ModifiedIs": False
        },
    },
    "danmu_props": {
        "settingDanmuData": {
            "Name": "setting_danmu_data_button",
            "Description": "弹幕数据设置",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_setting_danmu_data,
            "ModifiedIs": False
        },
        "applyDanmuCss": {
            "Name": "apply_danmu_css_button",
            "Description": "应用弹幕样式",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_apply_danmu_css,
            "ModifiedIs": False
        },
        "confirmDanmuWssPort": {
            "Name": "confirm_danmu_wss_port_button",
            "Description": "确认弹幕转发端口",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_confirm_danmu_wss_port,
            "ModifiedIs": False
        },
        "addDanmuRoomid": {
            "Name": "add_danmu_roomid_button",
            "Description": "添加直播间",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_add_danmu_roomid,
            "ModifiedIs": False
        },
        "delDanmuRoomid": {
            "Name": "del_danmu_roomid_button",
            "Description": "删除直播间",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_del_danmu_roomid,
            "ModifiedIs": False
        },
    },
    "danmu_onoff_props": {
        "startDanmuForwardingService": {
            "Name": "start_danmu_forwarding_service_button",
            "Description": "开启弹幕转发服务",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_danmu_forwarding_service,
            "ModifiedIs": False
        },
        "addDanmuBrowser": {
            "Name": "add_danmu_browser_button",
            "Description": "添加弹幕浏览器源",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_add_danmu_browser,
            "ModifiedIs": False
        },
        "startDanmu": {
            "Name": "start_danmu_button",
            "Description": "开启弹幕",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_start_danmu,
            "ModifiedIs": False
        },
        "stopDanmuForwardingService": {
            "Name": "stop_danmu_forwarding_service_button",
            "Description": "终止弹幕转发服务",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_stop_danmu_forwarding_service,
            "ModifiedIs": False
        },
        "removeDanmuBrowser": {
            "Name": "remove_danmu_browser_button",
            "Description": "移除弹幕浏览器源",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_remove_danmu_browser,
            "ModifiedIs": False
        },
        "stopDanmu": {
            "Name": "stop_danmu_button",
            "Description": "停止弹幕",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_stop_danmu,
            "ModifiedIs": False
        },
    },
    "danmu_send_props": {
        "mergeEmoticons": {
            "Name": "merge_emoticons_button",
            "Description": "输入表情",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_merge_emoticons,
            "ModifiedIs": False
        },
        "danmuSend": {
            "Name": "danmu_send_button",
            "Description": "发送",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_danmu_send,
            "ModifiedIs": False
        },
    },
    "script_set_props": {
        "updateScriptSet": {
            "Name": "update_script_set_button",
            "Description": "更新脚本设置",
            "Type": obs.OBS_BUTTON_DEFAULT,
            "Callback": ButtonFunction.button_function_update_script_set,
            "ModifiedIs": False
        },
    },
}

widget.widget_list = [
    "top_button",
    "start_script_button",
    "account_group",
    "login_status_textBox",
    "uid_comboBox",
    "login_button",
    "account_list_update_button",
    "qr_add_account_button",
    "qr_picture_display_button",
    "account_delete_button",
    "account_backup_button",
    "account_restore_button",
    "logout_button",
    "room_group",
    "room_status_textBox",
    "room_opened_button",
    "real_name_authentication_button",
    "live_broadcast_cover_group",
    "room_cover_view_button",
    "room_cover_fileDialogBox",
    "room_cover_update_button",
    "live_broadcast_title_group",
    "room_Titles_comboBox",
    "room_title_change_button",
    "live_broadcast_announcement_group",
    "room_news_textBox",
    "room_news_change_button",
    "live_streaming_section_group",
    "room_commonAreas_comboBox",
    "room_commonAreas_true_button",
    "room_parentArea_comboBox",
    "room_parentArea_true_button",
    "room_subArea_comboBox",
    "room_subArea_true_button",
    "live_group",
    "live_face_auth_button",
    "live_streaming_platform_comboBox",
    "live_start_button",
    "live_rtmp_address_copy_button",
    "live_rtmp_code_copy_button",
    "live_stop_button",
    "blive_web_jump_button",
    "booking_group",
    "booking_send_group",
    "live_bookings_day_digitalSlider",
    "live_bookings_day_true_button",
    "live_bookings_hour_digitalSlider",
    "live_bookings_hour_true_button",
    "live_bookings_minute_digitalSlider",
    "live_bookings_minute_true_button",
    "live_bookings_dynamic_checkBox",
    "live_bookings_title_textBox",
    "live_bookings_create_button",
    "live_bookings_comboBox",
    "live_bookings_cancel_button",
    "danmu_group",
    "danmu_number_of_comments_client_digitalSlider",
    "danmu_interval_number_of_comments_client_digitalSlider",
    "danmu_display_options_group",
    "enter_room_display_checkBox",
    "medal_display_checkBox",
    "medal_other_display_checkBox",
    "medal_un_light_display_checkBox",
    "line_break_display_checkBox",
    "tag_administrator_checkBox",
    "timestamp_display_checkBox",
    "danmu_number_of_cache_entries_digitalSlider",
    "danmu_cache_duration_digitalSlider",
    "danmu_face_picture_size_digitalSlider",
    "danmu_fan_medal_text_size_digitalSlider",
    "danmu_message_text_size_digitalSlider",
    "danmu_time_text_size_digitalSlider",
    "setting_danmu_data_button",
    "danmu_Web_css_textBox",
    "apply_danmu_css_button",
    "danmu_Web_socket_server_prot_textBox",
    "confirm_danmu_wss_port_button",
    "danmu_room_comboBox",
    "add_danmu_roomid_button",
    "del_danmu_roomid_button",
    "danmu_onoff_group",
    "start_danmu_forwarding_service_button",
    "add_danmu_browser_button",
    "start_danmu_button",
    "stop_danmu_forwarding_service_button",
    "remove_danmu_browser_button",
    "stop_danmu_button",
    "danmu_send_group",
    "danmu_emoticons_comboBox",
    "merge_emoticons_button",
    "danmu_send_text_textBox",
    "danmu_send_button",
    "script_set_group",
    "script_live_set_group",
    "link_stream_live_start_checkBox",
    "link_stream_live_stop_checkBox",
    "auto_fill_stream_server_checkBox",
    "script_danmu_set_group",
    "reset_danmu_source_checkBox",
    "update_script_set_button",
    "set_widget_visibility_button",
    "bottom_button",
]

widget.preliminary_configuration_control()

if widget.verification_number_controls:
    log_save(obs.LOG_INFO, "控件数量检测通过")
else:
    log_save(obs.LOG_ERROR, "⚾控件数量检测不通过：设定控件载入顺序时的控件数量 和 创建的控件对象数量 不统一")
