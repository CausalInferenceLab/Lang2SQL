# explore_schema 실제 행 실험 · 2026-12-09

샘플 최대 3행을 추가한 후보는 53/100, 기준은 50/100이었다.

| 대상 | 기준 정답/전체 | 기준 제출/전체 | 기준 정답/제출 | 후보 정답/전체 | 후보 제출/전체 | 후보 정답/제출 |
|---|---:|---:|---:|---:|---:|---:|
| 전체 | 50/100 | 89/100 | 50/89 | 53/100 | 96/100 | 53/96 |
| BIRD Dev | 25/50 | 45/50 | 25/45 | 26/50 | 48/50 | 26/48 |
| Spider 2.0-Lite SQLite | 25/50 | 44/50 | 25/44 | 27/50 | 48/50 | 27/48 |

정답 유지 43개, 오답 유지 40개, 오답→정답 10개, 정답→오답 7개다. 순변화는 +3%p다.

기준에서 미제출이었던 11문항 중 후보가 9문항을 제출했고 4문항을 맞혔다. 두 조건 모두 SQL을 제출한 문항에서는 6개가 개선되고 7개가 회귀했다. 제출한 SQL의 정답률은 56.2%(50/89)에서 55.2%(53/96)였다.

- 오답→정답 (10개) `bird:26`, `bird:317`, `spider:local002`, `spider:local054`, `spider:local099`, `spider:local132`, `spider:local195`, `spider:local262`, `spider:local263`, `spider:local274`
- 정답→오답 (7개) `bird:683`, `spider:local039`, `spider:local066`, `spider:local085`, `spider:local133`, `spider:local330`, `spider:local354`

[기준 판정](https://github.com/jhpark324/Lang2SQL/blob/7eb200ebeb8da116180255f534a2bcb9b4c1b1a9/bench/results/sqlite-100/2026-12-06-master-02b2b3f/grades.json) · [후보 판정](grades.json) · [공식 집계](summary.json) · [문항별 실행 지표](trace-counts.json)

## 실행 조건

기준 제품 `02b2b3f4264c982ca87b2e37f9a8c7ec697f7ab6`. 후보 제품 `9047b954761bd9fd0ccbba1e063e9d886e7d0a3f`. 평가기 `99d0bda27590cd1bd8660dc218844d0cc491baa8`. 매니페스트 SHA-256 `7665ac3ad28bf4f4c7c3dbd65455120efcddcfeda28195d84fd04950b021f9ae`. 두 실행 DB의 설정을 대조한 결과 제품 커밋만 달랐다. [후보 코드](https://github.com/jhpark324/Lang2SQL/commit/9047b954761bd9fd0ccbba1e063e9d886e7d0a3f) · [매니페스트](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite-comparison-50x2.json) · [평가 절차](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark/README.md)

각 문항을 한 번 측정했다. 모델은 `gpt-6-luna`, 추론 강도는 `none`, 최대 출력은 4,096토큰이다. 문항당 모델 요청 한도는 8회이고 4문항을 동시에 실행했다. 제품 도구 12개를 연결했다. Qdrant 벡터 검색은 껐다. 실행 환경은 CPython 3.13.14와 SQLite 3.53.1이다. BIRD Dev의 쉬움·보통·어려움 문항 수는 각각 17·17·16개다.

후보 전체 제품 테스트 538개 통과, 1개 건너뜀. 고정 평가기의 모의 모델로 두 행이 다음 요청에 들어가는 것을 확인했다. 실측 후 저장 SQL을 오프라인 재채점해 grades.json, summary.json, Spider CSV 48개의 파일 목록과 SHA-256이 모두 일치했다.

## 모델 요청과 도구 동작

| 실행 기록 지표 | 기준 | 후보 | 변화 |
|---|---:|---:|---:|
| explore_schema 사용 문항 | 100 | 100 | +0 |
| explore_schema 호출 | 122 | 120 | -2 |
| explore_schema 오류 응답 | 0 | 0 | +0 |
| 실제 행을 모델 요청에 전달한 문항 | 0 | 100 | +100 |
| 샘플 조회 실패 블록 | 0 | 0 | +0 |
| 전체 도구 호출 | 309 | 269 | -40 |
| 모델 요청 | 398 | 365 | -33 |
| 모델 응답 | 398 | 365 | -33 |
| 입력 토큰 | 1,753,400 | 1,761,523 | +8,123 |
| 출력 토큰 | 54,713 | 54,806 | +93 |
| 테이블을 지정한 상세 호출 | 122 | 120 | -2 |
| 요청 예산 소진 문항 | 5 | 2 | -3 |
| 최종 답변 없음 | 6 | 2 | -4 |
| 상세 호출당 평균 시간(ms) | 17.65 | 24.99 | +7.34 |

시간은 평가기가 상세 도구 호출을 시작한 때부터 결과를 받을 때까지 측정했다. 샘플 전달은 실제 행이 들어 있는 도구 응답 전체가 다음 모델 요청에 포함된 경우로 셌다. 기준 제품은 샘플 조회를 수행하지 않는다.

## 두 진단 문항

두 문항 모두 후보의 두 번째 모델 요청에서 아래 값을 확인했다. 두 실행 모두 각 문항의 첫 `run_sql`이 질문 전체에 답하는 첫 SQL이었다.

- **bird:26** — `schools`에서 (NULL, NULL), (`65`, `K-12 Schools (Public)`), (`66`, `High Schools (Public)`)가 `SOC`, `SOCType` 순서로 전달됐다. 기준의 `SOC = 'High School'`은 0행이었다. 후보는 `SOCType = 'High Schools (Public)'`을 사용했다. 후보 최종 결과는 6행이며 공식 판정은 `correct`다.
- **bird:1014** — `results`에서 경기 완주 시간과 최단 랩 시간이 (5690616, 1:27.452), (5696094, 1:27.739), (5698779, 1:28.090)로 전달됐다. 같은 요청에 `lapTimes`의 랩 기록 (1:49.088, 109088), (1:33.740, 93740), (1:31.600, 91600)도 있었다. 후보는 `lapTimes.milliseconds`를 숫자로 정렬해 서킷별 최단 랩을 골랐다. 국가와 운전자까지 포함한 4열을 반환했다. 기준 답안은 서킷과 시간 문자열 2열이다. 후보 공식 판정은 `incorrect`다.

고정 100문항의 단일 실행이다. 제품 기본값 변경에는 다른 실행에서의 재현성과 운영 데이터의 외부 모델 전달 범위를 함께 검토해야 한다. [이슈 #309](https://github.com/CausalInferenceLab/Lang2SQL/issues/309)

## 문항별 SQL과 실행 기록

- [submissions.json](submissions.json)은 원래 실행의 문항별 최종 SQL(96/100), 미제출 사유, EX 판정과 실행 설정을 담는다. BIRD의 제출·기준 결과는 열 이름, 행 수, 재생성한 CSV의 SHA-256으로 확인할 수 있다. Spider에는 원래 제출 CSV의 열 이름·행 수·SHA-256을 기록했다. 기준 결과표와 허용 대안은 매니페스트가 고정한다.
- [execution-log.jsonl](execution-log.jsonl)은 문항 시작·종료, 모델 요청·응답, 토큰 사용량, 도구 호출·결과와 오류 유형을 원본 이벤트 순서로 기록한다. 전체 1,468개 이벤트다. 원본 이벤트 번호를 유지하므로 번호가 연속되지 않을 수 있다.

공개 기록에는 최종 SQL과 실행을 검산하는 데 필요한 필드를 담았다. 전체 결과 행은 아래 절차로 원본 DB에서 재생성한다. 질문, 기준 SQL 또는 기준 결과표는 고정 매니페스트의 데이터셋에서 찾을 수 있다. EX와 질문 기준 판정의 차이는 [이슈 #379](https://github.com/CausalInferenceLab/Lang2SQL/issues/379)에서 다룬다.

### 저장된 SQL 재채점과 결과표 생성

위에 명시한 평가기 커밋을 체크아웃하고 평가기 디렉터리에서 실행한다. `ARTIFACTS`는 이 보고서와 `submissions.json`이 있는 디렉터리다. `DATA`는 원본 데이터 디렉터리다. `OUT`은 아직 존재하지 않는 출력 경로다. 매니페스트는 `bench/sqlite-comparison-50x2.json`를 사용한다. 이 절차는 모델 API를 호출하지 않는다.

```bash
MANIFEST=bench/sqlite-comparison-50x2.json
.venv/bin/python - "$ARTIFACTS" "$MANIFEST" "$DATA" "$OUT" <<'PYTHON'
import csv
import json
import os
import sys
import time
from pathlib import Path

from bench.sqlite_benchmark.dataset import load_suite
from bench.sqlite_benchmark.scoring import _query, score_suite
from bench.sqlite_benchmark.versioning import verify_rescore

os.environ["TZ"] = "UTC"
time.tzset()
artifacts, manifest_path, data, output = map(Path, sys.argv[1:])
bundle = json.loads((artifacts / "submissions.json").read_bytes())
verify_rescore(bundle["settings"], manifest_path)
manifest = json.loads(manifest_path.read_bytes())
suite = load_suite(manifest, data)
submissions = {key: case["submission"] for key, case in bundle["cases"].items()}
output.mkdir()
score_suite(suite, submissions, manifest["evaluation"], output)

runtime = manifest["evaluation"]["runtime"]
for case in suite.cases:
    if not case.key.startswith("bird:"):
        continue
    ident = case.key.split(":", 1)[1]
    queries = {
        "reference": suite.bird_gold[case.key],
        "submission": submissions[case.key].get("sql"),
    }
    for kind, sql in queries.items():
        if sql is None:
            continue
        columns, rows = _query(
            case.db_path, sql, runtime["sql_timeout_seconds"],
            runtime["final_result_row_limit"],
        )
        path = output / "bird-results" / kind / f"{ident}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(columns)
            writer.writerows(rows)
PYTHON
```

`OUT`에 문항별 판정과 전체 집계가 생성된다. BIRD는 `bird-results/reference`와 `bird-results/submission`에 문항 ID별 CSV를 생성한다. Spider가 포함된 실행은 `spider-results`에 제출 CSV를 생성한다. 저장 SQL로 재채점한 Spider 제출 CSV 48개와 판정·집계 JSON 2개가 원래 실행과 바이트 단위로 일치함을 확인했다.
