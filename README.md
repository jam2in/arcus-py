# arcus-py

[Arcus](https://github.com/naver/arcus) 캐시를 위한 Python 드라이버입니다.

## 요구 사항

- Python 3.11 이상

## 빌드

이 프로젝트는 [uv](https://docs.astral.sh/uv/)를 사용합니다.

```sh
uv sync
uv build
```

## 사용법

```python
>>> from arcus import Arcus
>>> client = Arcus("127.0.0.1:2181", "test")
>>> client.set("foo", "bar")
True
>>> client.get("foo")
'bar'
```

## 라이선스

Apache License 2.0을 따릅니다. 자세한 내용은 [LICENSE](LICENSE)를 참고하세요.
