# BIRD 열 설명을 적재한 Luna 실험

[#377](https://github.com/CausalInferenceLab/Lang2SQL/issues/377)의 BIRD Dev 50문항에서 모델은 50문항 모두 `explore_schema`로 테이블을 지정했다. 적재 조건에서는 해당 문항의 다음 모델 요청에 공식 열 설명이 전달됐다. 실행 결과가 기준 SQL과 일치한 문항은 양쪽 모두 26개였다.

| BIRD Dev 50문항 | 설명 미적재 (#376) | 설명 적재 |
| --- | ---: | ---: |
| 정답 / 전체 | 26/50 (52%) | 26/50 (52%) |
| 최종 SQL 제출 / 전체 | 48/50 (96%) | 49/50 (98%) |
| 정답 / 제출 | 26/48 (54.2%) | 26/49 (53.1%) |
| 쉬움 · 보통 · 어려움 정답 | 11/17 · 8/17 · 7/16 | 11/17 · 8/17 · 7/16 |

| 실행 로그 | 설명 미적재 | 설명 적재 |
| --- | ---: | ---: |
| 테이블을 지정한 문항 / 전체 | 50/50 | 50/50 |
| `explore_schema` 호출 / 도구 오류 | 57회 / 0회 | 60회 / 0회 |
| 공식 설명을 전달한 고유 호출 / 문항 | 0회 / 0문항 | 60회 / 50문항 |
| 모델 API 요청 | 173회 | 181회 |
| 입력 / 출력 토큰 | 802,683 / 15,685 | 884,903 / 16,522 |
| 호출 한도 소진 / 최종 답변 없음 | 1 / 1문항 | 0 / 1문항 |

정답 유지 25문항, 오답 유지 23문항, 개선 1문항, 회귀 1문항으로 순변화는 0%p였다. [문항별 검산 자료](cases.json)

- **개선된 `bird:683`**. 기준 실행은 소유자와 연결되지 않은 게시물도 비율의 분모에 넣었다. 적재 실행은 `posts`와 `users`를 내부 조인하여 정답 SQL과 같은 분모를 사용했다.
- **회귀한 `bird:317`**. 적재 실행은 발암성 분자만 분모에 넣고 0~1 비율을 제출했다. 정답 SQL은 모든 분자를 분모에 넣고 100을 곱한 백분율을 반환한다.
- **계속 오답인 `bird:523`**. 기준은 첫 호출에 `["sets", "cards"]`를 보냈고 카드 이름을 언어로 집계했다. 적재 실행은 첫 호출에 `["sets", "cards", "set_translations"]`를 보냈다. 그 응답으로 `set_translations.language`의 설명을 받았고 최종 SQL도 이 열을 사용했다. 적재 실행은 세트 코드로 조인하고 4년간 세트 수를 4로 나눴다. 정답 SQL은 두 테이블의 `id`로 조인하고 출시일별로 계산한 평균 ID를 4로 나눴다. 조인과 집계가 달라 결과가 일치하지 않았다. 두 첫 요청은 동일했고 모델은 설명을 보기 전에 테이블을 골랐다. 이번 로그로는 설명이 첫 선택을 바꿨다고 판단할 수 없다.

## 해석 범위

모델이 받은 최초 요청 전문은 같은 문항끼리 50/50건 일치했다. 양쪽의 모든 API 요청에서 도구 정의와 순서가 일치했다. 저장 설정에서 바뀐 항목은 열 사전 해시, BIRD만 실행하면서 조정한 전체 분모와 전체 호출 한도, 평가기·실행 코드·매니페스트의 식별자다. 저장된 SQL을 오프라인 재채점한 결과 `grades.json`과 `summary.json`의 SHA-256이 실측 직후와 각각 일치했다.

이 결과는 열 설명을 모델에 전달하는 경로가 동작함을 확인한다. 문항당 한 번씩 실행했고 미적재 조건은 같은 날 먼저 수행한 #376 실측을 재사용했다. BIRD 요청·도구 이벤트는 2026-12-09 UTC 기준 미적재 07:55~07:56, 적재 14:13~14:15에 기록됐다. 양쪽 API 응답은 모델 이름만 반환했고 서버 버전 식별자(system_fingerprint)는 비어 있었다. 첫 호출의 테이블 선택과 개선·회귀 두 건에는 모델의 실행 간 변동도 포함될 수 있다. 이번 표본에서는 정확도 향상을 관찰하지 못했다.

## 재현

| 항목 | 고정값 |
| --- | --- |
| 양쪽 제품 | [#375에서 측정한 제품 9047b95](https://github.com/jhpark324/Lang2SQL/commit/9047b954761bd9fd0ccbba1e063e9d886e7d0a3f) |
| 설명 미적재 실행 | [#376의 실행 보고서](https://github.com/jhpark324/Lang2SQL/blob/5c22969b0519bbc7b645ce46feea07f94a3962c2/bench/results/sqlite-100/2026-12-09-schema-samples/README.md)의 BIRD 50문항 |
| 기준 평가기 | [99d0bda](https://github.com/jhpark324/Lang2SQL/tree/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark) |
| 설명 적재 평가기 | [4592216](https://github.com/jhpark324/Lang2SQL/commit/45922168eaf34515600a067d4a062cd64e54fdde) |
| 실측 매니페스트 | [bird-column-notes.json](https://github.com/jhpark324/Lang2SQL/blob/45922168eaf34515600a067d4a062cd64e54fdde/bench/bird-column-notes.json), SHA-256 `79f9ac31b014c50fa42e6a129011a7cb3a27d30e762fc9bd80ae4c900de205c8` |
| 모델·도구 | `gpt-6-luna`, reasoning effort `none`, 출력 한도 4,096토큰, 문항당 최대 8회, 동시 4문항, 도구 12개, Qdrant 꺼짐 |
| 데이터·환경 | BIRD 교정판 질문과 evidence, 쉬움 17·보통 17·어려움 16문항. CPython 3.13.14, SQLite 3.53.1, SQLite 시간 2026-12-06 UTC |

`DATA`는 기존 평가기 데이터 디렉터리다. 평가기는 BIRD만 실행해도 Spider 원본 질문·채점기·채점 설정 파일의 해시를 확인한다. `BIRD_DESCRIPTION_ZIP`은 BIRD 공식 `dev.zip` 안의 `dev_databases.zip` 경로다. 나머지 원본과 잠금 환경은 [평가기 준비 절차](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark/README.md)를 따른다.

독립된 제품 체크아웃 `PRODUCT`와 실측 평가기 체크아웃 `EVALUATOR`를 위 SHA에 맞춘다. 아래 명령은 평가기 루트에서 실행한다. `OUT`에는 새 실행 경로를 지정한다. 실측에는 환경변수 `OPENAI_API_KEY`가 필요하다.

```bash
export BIRD_DESCRIPTION_ZIP=/absolute/path/to/dev_databases.zip
cd "$EVALUATOR"
uv sync --locked --python 3.13.14 --extra benchmark
manifest=bench/bird-column-notes.json
.venv/bin/python -m bench.sqlite_benchmark check --manifest "$manifest" --data-dir "$DATA" --product-root "$PRODUCT"
.venv/bin/python -m bench.sqlite_benchmark run --manifest "$manifest" --data-dir "$DATA" --product-root "$PRODUCT" --output "$OUT"
.venv/bin/python -m bench.sqlite_benchmark score --manifest "$manifest" --data-dir "$DATA" --output "$OUT"
```

[prepare.py](prepare.py)는 기준 평가기의 새 체크아웃에 [worker.patch](worker.patch)와 [bird_notes.py](bird_notes.py)를 적용하고 실측용 매니페스트를 만든다. 준비 스크립트로 재구성할 때는 아래처럼 평가기 변경 파일을 커밋한 뒤 위의 실행 명령을 사용한다. 재구성한 커밋은 자체 SHA로 기록된다. 실측 평가기 SHA를 직접 체크아웃하면 이 준비 단계는 생략한다.

```bash
python3 "$EXPERIMENT/prepare.py" "$EVALUATOR"
git -C "$EVALUATOR" add bench/bird-column-notes.json bench/sqlite_benchmark/bird_notes.py bench/sqlite_benchmark/worker.py
git -C "$EVALUATOR" commit -m "bench: prepare BIRD column notes evaluator"
```

CSV 75개에서 실제 열 이름과 비어 있지 않은 `column_description`만 읽는다. UTF-8로 해석할 수 없는 네 파일에는 CP1252를 사용한다. 파일명과 원본 바이트의 해시를 합산해 고정값과 대조한다. 각 문항은 빈 SQLite 저장소로 시작한다. 평가기가 준비 단계에서만 관리자 권한으로 `save_column_notes`를 호출한다. 모델에는 기존 연결과 도구 권한을 전달한다.

[compare.py](compare.py)는 양쪽 비공개 실행 추적과 공식 CSV에서 [cases.json](cases.json)을 생성한다. 공개 파일에는 상태·호출 수·토큰 수·첫 요청의 일치 여부와 523번의 테이블 선택을 담았다. `note_delivered_calls`는 해당 테이블·열의 공식 설명이 도구 응답에 있고, 같은 호출 ID와 응답 전문이 바로 다음 모델 요청에 포함된 고유 호출 수다. 뒤의 요청에서 처음 나타난 응답은 집계에서 제외한다. 이 지표는 전달을 확인한다. 모델이 어느 설명을 판단에 썼는지는 개별 SQL과 호출 순서에서 따로 살펴야 한다.

```bash
python3 "$EXPERIMENT/compare.py" "$BASELINE_OUT" "$OUT" "$EVALUATOR/bench/bird-column-notes.json" "$BIRD_DESCRIPTION_ZIP" > cases.json
```
