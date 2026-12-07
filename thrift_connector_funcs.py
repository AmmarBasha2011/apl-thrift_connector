"""مولّد تلقائياً — مكتبة thrift_connector لـ APL.

مكتبة thrift_connector للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية thrift_connector، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

THRIFT_CONNECTOR_FUNCS = {
    "ثريفت_كونيكتور_تورنادو_تورنادو_أساس_كلينت_بول": "thrift_connector.tornado.TornadoBaseClientPool",
    "ثريفت_كونيكتور_تورنادو_تورنادو_أساس_كلينت_بول_جلب_كلينت": "thrift_connector.tornado.TornadoBaseClientPool.get_client",
    "ثريفت_كونيكتور_تورنادو_تورنادو_أساس_كلينت_بول_جلب_كلينت_فروم_بول": "thrift_connector.tornado.TornadoBaseClientPool.get_client_from_pool",
    "ثريفت_كونيكتور_تورنادو_تورنادو_أساس_كلينت_بول_كونيكتيون_كتكس": "thrift_connector.tornado.TornadoBaseClientPool.connection_ctx",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت": "thrift_connector.tornado.TornadoThriftPyClient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_تيست_كونيكتيون": "thrift_connector.tornado.TornadoThriftPyClient.test_connection",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.tornado.TornadoThriftPyClient.get_protoco_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.tornado.TornadoThriftPyClient.get_transport_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_جلب_تكلينت": "thrift_connector.tornado.TornadoThriftPyClient.get_tclient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_جلب_سوكيت_فاكتوري": "thrift_connector.tornado.TornadoThriftPyClient.get_socket_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_جلب_مهلة": "thrift_connector.tornado.TornadoThriftPyClient.get_timeout",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_ضبط_كلينت_مهلة": "thrift_connector.tornado.TornadoThriftPyClient.set_client_timeout",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_بي_كلينت_ضبط_مهلة": "thrift_connector.tornado.TornadoThriftPyClient.set_timeout",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت": "thrift_connector.tornado.TornadoThriftClient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_تيست_كونيكتيون": "thrift_connector.tornado.TornadoThriftClient.test_connection",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.tornado.TornadoThriftClient.get_protoco_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.tornado.TornadoThriftClient.get_transport_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_جلب_تكلينت": "thrift_connector.tornado.TornadoThriftClient.get_tclient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_جلب_سوكيت_فاكتوري": "thrift_connector.tornado.TornadoThriftClient.get_socket_factory",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_جلب_مهلة": "thrift_connector.tornado.TornadoThriftClient.get_timeout",
    "ثريفت_كونيكتور_تورنادو_تورنادو_ثريفت_كلينت_ضبط_مهلة": "thrift_connector.tornado.TornadoThriftClient.set_timeout",
    "ثريفت_كونيكتور_تورنادو_تورنادو_راوند_روبين_مولتي_سيرفير_كلينت": "thrift_connector.tornado.TornadoRoundRobinMultiServerClient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_راوند_روبين_مولتي_سيرفير_كلينت_يلد_سيرفير": "thrift_connector.tornado.TornadoRoundRobinMultiServerClient.yield_server",
    "ثريفت_كونيكتور_تورنادو_تورنادو_عشوائي_مولتي_سيرفير_كلينت": "thrift_connector.tornado.TornadoRandomMultiServerClient",
    "ثريفت_كونيكتور_تورنادو_تورنادو_عشوائي_مولتي_سيرفير_كلينت_يلد_سيرفير": "thrift_connector.tornado.TornadoRandomMultiServerClient.yield_server",
    "ثريفت_كونيكتور_تورنادو_تورنادو_كلينت_بول": "thrift_connector.tornado.TornadoClientPool",
    "ثريفت_كونيكتور_تورنادو_تورنادو_مولتي_سيرفير_كلينت_أساس": "thrift_connector.tornado.TornadoMultiServerClientBase",
    "ثريفت_كونيكتور_تورنادو_تورنادو_مولتي_سيرفير_كلينت_أساس_ضبط_سيرفيرس": "thrift_connector.tornado.TornadoMultiServerClientBase.set_servers",
    "ثريفت_كونيكتور_تورنادو_تورنادو_هيرتبيت_كلينت_بول": "thrift_connector.tornado.TornadoHeartbeatClientPool",
    "ثريفت_كونيكتور_تورنادو_تورنادو_هيرتبيت_كلينت_بول_جلب_كلينت_فروم_بول": "thrift_connector.tornado.TornadoHeartbeatClientPool.get_client_from_pool",
    "ثريفت_كونيكتور_تورنادو_تورنادو_هيرتبيت_كلينت_بول_مينتين_كونيكتيونس": "thrift_connector.tornado.TornadoHeartbeatClientPool.maintain_connections",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول": "thrift_connector.connection_pool.BaseClientPool",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_امسح": "thrift_connector.connection_pool.BaseClientPool.clear",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_انوتات": "thrift_connector.connection_pool.BaseClientPool.annotate",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_برودوك_كلينت": "thrift_connector.connection_pool.BaseClientPool.produce_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_بوت_باك_كونيكتيون": "thrift_connector.connection_pool.BaseClientPool.put_back_connection",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_بول_حجم": "thrift_connector.connection_pool.BaseClientPool.pool_size",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_جلب_كلينت": "thrift_connector.connection_pool.BaseClientPool.get_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_جلب_كلينت_فروم_بول": "thrift_connector.connection_pool.BaseClientPool.get_client_from_pool",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_ريجيستير_بعد_أغلق_فونك": "thrift_connector.connection_pool.BaseClientPool.register_after_close_func",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_سيجنال_هاندلير": "thrift_connector.connection_pool.BaseClientPool.signal_handler",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_فيل_كونيكتيون_بول": "thrift_connector.connection_pool.BaseClientPool.fill_connection_pool",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_كونيكتيون_كتكس": "thrift_connector.connection_pool.BaseClientPool.connection_ctx",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_ماك_تيمبوراري_كلينت": "thrift_connector.connection_pool.BaseClientPool.make_temporary_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_أساس_كلينت_بول_مفاتيح": "thrift_connector.connection_pool.BaseClientPool.keys",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت": "thrift_connector.connection_pool.ThriftBaseClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_أغلق": "thrift_connector.connection_pool.ThriftBaseClient.close",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_تيست_كونيكتيون": "thrift_connector.connection_pool.ThriftBaseClient.test_connection",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.connection_pool.ThriftBaseClient.get_protoco_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.connection_pool.ThriftBaseClient.get_transport_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_جلب_تكلينت": "thrift_connector.connection_pool.ThriftBaseClient.get_tclient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_جلب_سوكيت_فاكتوري": "thrift_connector.connection_pool.ThriftBaseClient.get_socket_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_جلب_مهلة": "thrift_connector.connection_pool.ThriftBaseClient.get_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_ضبط_كلينت_مهلة": "thrift_connector.connection_pool.ThriftBaseClient.set_client_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_ضبط_لاتيست_وس_وقت": "thrift_connector.connection_pool.ThriftBaseClient.set_latest_use_time",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_ضبط_مهلة": "thrift_connector.connection_pool.ThriftBaseClient.set_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_كونيكت": "thrift_connector.connection_pool.ThriftBaseClient.connect",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_هل_تيريد": "thrift_connector.connection_pool.ThriftBaseClient.is_tired",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_هل_منتهي": "thrift_connector.connection_pool.ThriftBaseClient.is_expired",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_ينكر_وس_عدد": "thrift_connector.connection_pool.ThriftBaseClient.incr_use_count",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_أساس_كلينت_ينيت_كلينت": "thrift_connector.connection_pool.ThriftBaseClient.init_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت": "thrift_connector.connection_pool.ThriftPyBaseClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت_جلب_تكلينت": "thrift_connector.connection_pool.ThriftPyBaseClient.get_tclient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت_جلب_سوكيت_فاكتوري": "thrift_connector.connection_pool.ThriftPyBaseClient.get_socket_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت_جلب_مهلة": "thrift_connector.connection_pool.ThriftPyBaseClient.get_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت_ضبط_مهلة": "thrift_connector.connection_pool.ThriftPyBaseClient.set_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_أساس_كلينت_ينيت_كلينت": "thrift_connector.connection_pool.ThriftPyBaseClient.init_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_سي_كلينت": "thrift_connector.connection_pool.ThriftPyCyClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_سي_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.connection_pool.ThriftPyCyClient.get_protoco_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_سي_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.connection_pool.ThriftPyCyClient.get_transport_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_كلينت": "thrift_connector.connection_pool.ThriftPyClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.connection_pool.ThriftPyClient.get_protoco_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_بي_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.connection_pool.ThriftPyClient.get_transport_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت": "thrift_connector.connection_pool.ThriftClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_جلب_بروتوكو_فاكتوري": "thrift_connector.connection_pool.ThriftClient.get_protoco_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_جلب_ترانسبورت_فاكتوري": "thrift_connector.connection_pool.ThriftClient.get_transport_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_جلب_تكلينت": "thrift_connector.connection_pool.ThriftClient.get_tclient",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_جلب_سوكيت_فاكتوري": "thrift_connector.connection_pool.ThriftClient.get_socket_factory",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_جلب_مهلة": "thrift_connector.connection_pool.ThriftClient.get_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_ضبط_مهلة": "thrift_connector.connection_pool.ThriftClient.set_timeout",
    "ثريفت_كونيكتور_كونيكتيون_بول_ثريفت_كلينت_ينيت_كلينت": "thrift_connector.connection_pool.ThriftClient.init_client",
    "ثريفت_كونيكتور_كونيكتيون_بول_راوند_روبين_مولتي_سيرفير_كلينت": "thrift_connector.connection_pool.RoundRobinMultiServerClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_راوند_روبين_مولتي_سيرفير_كلينت_يلد_سيرفير": "thrift_connector.connection_pool.RoundRobinMultiServerClient.yield_server",
    "ثريفت_كونيكتور_كونيكتيون_بول_عشوائي_مولتي_سيرفير_كلينت": "thrift_connector.connection_pool.RandomMultiServerClient",
    "ثريفت_كونيكتور_كونيكتيون_بول_عشوائي_مولتي_سيرفير_كلينت_يلد_سيرفير": "thrift_connector.connection_pool.RandomMultiServerClient.yield_server",
    "ثريفت_كونيكتور_كونيكتيون_بول_فاليدات_هوست_بورت": "thrift_connector.connection_pool.validate_host_port",
    "ثريفت_كونيكتور_كونيكتيون_بول_كلينت_بول": "thrift_connector.connection_pool.ClientPool",
    "ثريفت_كونيكتور_كونيكتيون_بول_كلينت_بول_ضبط_سيرفيرس": "thrift_connector.connection_pool.ClientPool.set_servers",
    "ثريفت_كونيكتور_كونيكتيون_بول_كلينت_بول_فيل_كونيكتيون_بول": "thrift_connector.connection_pool.ClientPool.fill_connection_pool",
    "ثريفت_كونيكتور_كونيكتيون_بول_كلينت_بول_يلد_سيرفير": "thrift_connector.connection_pool.ClientPool.yield_server",
    "ثريفت_كونيكتور_كونيكتيون_بول_مولتي_سيرفير_كلينت_أساس": "thrift_connector.connection_pool.MultiServerClientBase",
    "ثريفت_كونيكتور_كونيكتيون_بول_مولتي_سيرفير_كلينت_أساس_ضبط_سيرفيرس": "thrift_connector.connection_pool.MultiServerClientBase.set_servers",
    "ثريفت_كونيكتور_كونيكتيون_بول_هيرتبيت_كلينت_بول": "thrift_connector.connection_pool.HeartbeatClientPool",
    "ثريفت_كونيكتور_كونيكتيون_بول_هيرتبيت_كلينت_بول_جلب_كلينت_فروم_بول": "thrift_connector.connection_pool.HeartbeatClientPool.get_client_from_pool",
    "ثريفت_كونيكتور_كونيكتيون_بول_هيرتبيت_كلينت_بول_مينتين_كونيكتيونس": "thrift_connector.connection_pool.HeartbeatClientPool.maintain_connections",
    "ثريفت_كونيكتور_هوكس_ابي_استدعاء_كونتيكست": "thrift_connector.hooks.api_call_context",
    "ثريفت_كونيكتور_هوكس_ثريفت_كونيكتور_هوك": "thrift_connector.hooks.ThriftConnectorHook",
    "ثريفت_كونيكتور_هوكس_ثريفت_كونيكتور_هوك_ريجيستير": "thrift_connector.hooks.ThriftConnectorHook.register",
    "ثريفت_كونيكتور_هوكس_ثريفت_كونيكتور_هوك_سيند": "thrift_connector.hooks.ThriftConnectorHook.send",
    "ثريفت_كونيكتور_هوكس_كلينت_جلب_هوك": "thrift_connector.hooks.client_get_hook",
}

THRIFT_CONNECTOR_CONSTS = {
    "ثريفت_كونيكتور_كونيكتيون_بول_سيجنال_CLOSE_NAME": "thrift_connector.connection_pool.SIGNAL_CLOSE_NAME",
}

IMPORT_MODULES = ['thrift_connector', 'thrift_connector.connection_pool', 'thrift_connector.hooks', 'thrift_connector.tornado']
IMPORT_CHECK = r"(?<![\w.])(?:thrift_connector)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

THRIFT_CONNECTOR_HELP = [
    "# thrift_connector - مكتبة thrift_connector للغة APL",
]

_THRIFT_CONNECTOR_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _thrift_connector_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in THRIFT_CONNECTOR_CONSTS:
        return THRIFT_CONNECTOR_CONSTS[word]
    if word in THRIFT_CONNECTOR_FUNCS:
        return THRIFT_CONNECTOR_FUNCS[word] + (open_paren or "")
    return match.group(0)


def THRIFT_CONNECTOR_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _THRIFT_CONNECTOR_TOKEN.sub(_thrift_connector_replace, text)
