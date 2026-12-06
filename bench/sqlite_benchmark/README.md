# Lang2SQL SQLite 100문항 평가

같은 질문과 채점기로 서로 다른 Lang2SQL 커밋을 비교한다. 데이터셋별 점수는 여기서 선택한 50문항에 대한 결과다. [평가 매니페스트](../sqlite-comparison-50x2.json)에 질문 ID, 원본 해시, 입력 지침, 도구 목록과 호출 예산이 있다.

| 데이터셋 | 선정 범위 | 첫 사용자 메시지 | 채점 |
| --- | --- | --- | --- |
| BIRD Dev | DB 11개, simple 17개, moderate 17개, challenging 16개 | 원문 질문. 단서가 있는 47문항에는 `[BIRD evidence]` 뒤에 단서 전문을 붙인다. | 같은 DB에서 제출 SQL과 기준 SQL을 실행한다. 열 순서를 유지한 행 집합이 같으면 1점이다. |
| Spider 2.0-Lite SQLite | SQLite 후보 135문항 중 채점 열을 검토한 90문항에서 DB 24개, 50문항 선정 | 원문 질문. 문서를 지정한 5문항에는 `[Reference document: 파일명]` 뒤에 문서 전문을 붙인다. | 제출 SQL의 결과를 CSV로 저장한다. 공식 `exec_result` 비교 함수에 문항별 비교 열, 행 순서 규칙과 허용 정답표를 전달한다. |

BIRD 148번과 194번의 정답 SQL은 실행 날짜를 참조한다. 도구 호출과 채점은 SQLite의 현재 시각을 `2026-12-06 00:00:00` UTC로 고정한다. CLI는 `localtime`과 `utc` 변환에도 UTC 시간대를 사용한다. 실행 기록에는 실제 이벤트 시각을 저장한다.

## 평가기와 제품 버전 고정

평가기 커밋은 문항과 채점 방법을 정한다. 제품 커밋은 질문에 답할 Lang2SQL을 정한다. 같은 평가기로 기준 제품과 변경 제품을 각각 실행한다. 제품 브랜치마다 평가기 PR을 체리픽할 필요가 없다.

1. 병합 후 원격 `master`에 들어간 **전체 커밋 SHA**를 평가기 버전으로 기록한다. 병합 전에는 PR의 전체 head SHA로 검증할 수 있다. 스쿼시 병합은 새 SHA를 만들므로 공식 비교에 사용할 SHA를 한 번 선택한다.
2. 저장소에서 두 작업 디렉터리(worktree)를 만든다. 아래에서 `EVAL_SHA`는 선택한 평가기 SHA다. `PRODUCT_SHA`의 초기값은 벤치마크를 설계할 때 확인한 원격 `master`다.

```bash
PRODUCT_SHA=02b2b3f4264c982ca87b2e37f9a8c7ec697f7ab6
git worktree add --detach ../lang2sql-eval "$EVAL_SHA"
git worktree add --detach ../lang2sql-product "$PRODUCT_SHA"
cd ../lang2sql-eval
uv sync --locked --python 3.13.14 --extra benchmark
```

3. 다음 비교에서는 같은 평가기 디렉터리를 사용한다. 제품 디렉터리를 비교할 커밋으로 전환한다. `--product-commit`에도 그 SHA를 주고 새 출력 경로를 쓴다. `run`은 제품의 실제 HEAD, 두 체크아웃의 실행 관련 파일, 잠금 파일과 환경을 검사한다. 도구 목록이나 채점 규칙을 바꾸는 실험에는 새 평가기 SHA를 지정하고 두 제품을 다시 평가한다.

## 데이터 준비

원본을 아래 구조로 배치한다. 이미 받은 파일은 심볼릭 링크로 연결할 수 있다.

```text
benchmark-data/
  bird/dev.json
  bird/databases/<db_id>.sqlite
  spider2-lite/spider2-lite.jsonl
  spider2-lite/resource/documents/
  spider2-lite/evaluation_suite/evaluate.py
  spider2-lite/evaluation_suite/gold/spider2lite_eval.jsonl
  spider2-lite/evaluation_suite/gold/exec_result/
  spider-databases/<db>.sqlite
```

- BIRD의 2025-11-06 교정판 질문 파일을 `bird/dev.json`으로 저장한다. 공식 개발 세트의 `dev_20240627/dev_databases.zip`에서 DB별 SQLite 파일을 꺼낸다. [고정한 질문 파일](https://huggingface.co/datasets/birdsql/bird_sql_dev_20251106/resolve/3c11fb193e5439b338e23677fa0aae11e8b85db9/data/dev_20251106-00000-of-00001.json) · [공식 DB 배포본](https://bird-bench.oss-cn-beijing.aliyuncs.com/dev.zip) · [BIRD EX 채점기](https://github.com/AlibabaResearch/DAMO-ConvAI/blob/dec31ae335d7a5168ee17d5cc40c105e0da66d4e/bird/llm/src/evaluation.py)
- Spider는 고정 커밋의 `spider2-lite` 디렉터리를 사용한다. 공식 배포본에서 SQLite DB를 꺼내 `spider-databases/`에 둔다. [고정한 Spider 소스와 채점기](https://github.com/xlang-ai/Spider2/tree/cafb867313aab4e674652054198f383cf4018943/spider2-lite) · [SQLite DB 배포본](https://drive.usercontent.google.com/download?id=1coEVsCZq-Xvj9p2TnhBFoFTsY-UoYGmG&export=download&authuser=0)

## 실행

평가기 디렉터리에서 실행한다. `DATA`는 데이터 경로이고 `OUT`은 새 실행 경로다. `check`는 입력 파일과 DB의 SHA-256을 확인한다. `--show-input`은 모델의 첫 사용자 메시지를 출력한다. 두 명령은 API 키 없이 실행할 수 있다.

```bash
DATA="$PWD/benchmark-data"
OUT="$PWD/bench-runs/baseline-01"
PRODUCT=../lang2sql-product
.venv/bin/python -m bench.sqlite_benchmark check --data-dir "$DATA" --product-root "$PRODUCT" --product-commit "$PRODUCT_SHA"
.venv/bin/python -m bench.sqlite_benchmark check --data-dir "$DATA" --product-root "$PRODUCT" --product-commit "$PRODUCT_SHA" --show-input spider:local009
```

실측을 시작할 때 실행자가 `OPENAI_API_KEY`를 환경변수로 주입한다. `run`은 문항마다 빈 세션과 읽기 전용 SQLite 연결을 만든다. `ContextConcierge.build_context`가 도구를 연결하고 제품의 `agent_loop`가 `gpt-6-luna`를 호출한다. 모든 문항을 마치면 채점까지 실행한다.

```bash
.venv/bin/python -m bench.sqlite_benchmark run --data-dir "$DATA" --product-root "$PRODUCT" --product-commit "$PRODUCT_SHA" --output "$OUT"
```

- 제품 도구는 `run_sql`, `calendar_interval_sql`, `fixed_decimal_sql`, `integer_ratio_sql`, `explore_schema`, `enrich_schema`, `org_setup`, `term_custom`, `ask_user`, `remember`, `ingest_doc`, `confirm_ingest` 순서로 연결한다. 문항마다 빈 시맨틱 저장소를 사용하고 Qdrant를 끈다. 모델은 도구로 DB 스키마를 탐색한다. 정답은 평가기에서만 사용한다.
- 모델에는 단일 SQL 코드 블록을 요청한다. 설명과 함께 `sql`로 표시한 코드 블록 하나가 오면 그 안의 `SELECT` 또는 `WITH … SELECT` 한 문장을 접수한다. 응답 전체가 SQL 한 문장이어도 접수한다. 되묻기, 여러 코드 블록, 잘못된 SQL, 모델의 호출 예산 소진은 0점이다. 중간 도구 호출에서 성공한 SQL은 점수에 영향을 주지 않는다.
- 문항당 세션 하나를 실행한다. 본 모델 요청, 보조 도구 요청, 전송 재시도를 모두 합해 문항당 최대 8회이고 전체 최대 800회다. 기본값은 추론 강도 `none`, 호출당 출력 4,096토큰, 최대 동시 문항 4개다. API 제한 시간은 120초, 문항은 480초, SQL은 30초다. 최종 결과는 최대 100,000행이다. 연결 오류, 요청 시간 초과, HTTP 429는 남은 예산 안에서 한 번 재시도한다.

## 실행 추적과 재채점

`trace`는 실행 중에도 한 문항의 이벤트를 발생 순서대로 JSON Lines로 출력한다. 각 요청은 전송 직전에 호출 번호와 함께 디스크에 기록한다. 같은 번호로 응답이나 전송 오류를 찾을 수 있다. 실제 모델 식별자, 응답 ID, 제공된 토큰 사용량과 `system_fingerprint`를 기록한다. 호출 사이의 도구 이름, 인자와 반환값도 볼 수 있다. 같은 이름의 서버 모델은 제공자가 갱신할 수 있어 실행 시각도 함께 보관한다.

```bash
.venv/bin/python -m bench.sqlite_benchmark trace --output "$OUT" --case spider:local009
.venv/bin/python -m bench.sqlite_benchmark score --data-dir "$DATA" --output "$OUT"
```

`score`는 저장된 최종 SQL을 원본 DB에 다시 실행한다. 제품 체크아웃과 모델 키 없이 같은 평가기에서 재채점할 수 있다. 중단된 문항이나 채점 환경 오류가 있으면 해당 집계의 정확도는 `null`이고 명령은 종료 코드 2를 반환한다.

| 실행 디렉터리 안의 파일 | 보관하는 내용 |
| --- | --- |
| `run.sqlite3` | `run`에 두 커밋 SHA, 매니페스트·코드·잠금 파일 해시, 실행 환경과 설정을 저장한다. `cases`에 문항 상태, 호출 횟수, 최종 응답과 SQL을 저장한다. `events`에 시간순 기록을 저장한다. |
| `grades.json` | 문항별 정오, 실행 오류와 실패 사유 |
| `spider-results/<id>.csv` | 결과표를 생성한 Spider 문항의 제출 CSV |
| `summary.json` | 데이터셋별·BIRD 난이도별 정답 수와 정답률, 전체 100문항의 결과와 완료 여부 |

프로세스를 중단한 뒤에는 같은 인자에 `--resume`을 추가한다. 완료 문항은 보존한다. 아직 요청을 예약하지 않은 문항은 다시 시작한다. 이미 요청을 예약한 채로 중단된 문항은 `interrupted`로 남긴다. 서버가 이미 처리했을 수 있는 요청의 중복 전송을 막기 위해서다. 전체를 새로 측정하려면 다른 출력 경로에 별도 실행으로 기록한다.

Git에는 평가기, 매니페스트와 원본 해시를 보관한다. 원본 데이터와 실행 디렉터리는 Git 밖에 보관한다. 팀 공유 시에는 실행이 종료된 후 디렉터리 전체를 같은 실행 ID로 보관한다. 요청과 도구 결과에는 질문 원문과 DB에서 조회한 값이 들어갈 수 있다. 결과를 비교할 때는 `grades.json`의 같은 문항 ID를 연결해 정오가 바뀐 문항을 확인한다.
