from cdc_kafka.helpers import redact_secrets


def test_redacts_secret_keys_and_nested_values():
    out = redact_secrets({
        'db_conn_string': 'DRIVER=x;PWD=hunter2;',
        'kafka_bootstrap_servers': 'broker:9092',
        'extra_kafka_producer_config': {'sasl.password': 'p', 'linger.ms': '5'},
        'http_metrics_headers': {'Authorization': 'Bearer abc'},
    })
    assert out['db_conn_string'] == '********'
    assert out['kafka_bootstrap_servers'] == 'broker:9092'
    assert out['extra_kafka_producer_config'] == {'sasl.password': '********', 'linger.ms': '5'}
    assert out['http_metrics_headers'] == '********'


def test_scrubs_pwd_inside_non_secret_keys():
    assert redact_secrets({'note': 'UID=u;PWD={a}}b};X=1'})['note'] == 'UID=u;PWD=********;X=1'


def test_empty_secret_values_are_left_alone():
    assert redact_secrets({'password': None, 'token': ''}) == {'password': None, 'token': ''}
