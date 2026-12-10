# SQLite 제출 SQL 의미 평가

[이슈 #379](https://github.com/CausalInferenceLab/Lang2SQL/issues/379)의 실험이다. 세 실행에서 제출 SQL 234건을 가져와 GPT-6 Sol과 Jev 1.14로 각각 채점했다. SQL 미제출 16건은 원래 상태를 기록하고 실행 전체를 분모로 사용했다. 각 모델은 같은 질문, 단서, SQL과 결과표를 받았다. 기존 실행 정확도(EX)는 판정 후 실행 ID와 문항 ID로 연결했다.

## 결과

| 실행 | 기존 EX | GPT-6 Sol | Jev 1.14 | GPT-6 Sol · EX 0 → 정답 / EX 1 → 오답 | Jev · EX 0 → 정답 / EX 1 → 오답 |
|---|---:|---:|---:|---:|---:|
| [#374 기준 실행](https://github.com/CausalInferenceLab/Lang2SQL/pull/374) | 50/100 | 63/100 | 56/100 | 15 / 2 | 9 / 3 |
| [#376 샘플 행](https://github.com/CausalInferenceLab/Lang2SQL/pull/376) | 53/100 | 68/100 | 60/100 | 19 / 4 | 12 / 5 |
| [#378 BIRD 열 설명](https://github.com/CausalInferenceLab/Lang2SQL/pull/378) | 26/50 | 41/50 | 32/50 | 17 / 2 | 10 / 4 |

EX에서 0점인 SQL 제출 105건 중 28건을 두 모델 모두 정답으로 판정했다. EX에서 1점인 129건 중 7건을 두 모델 모두 오답으로 판정했다. 두 모델은 제출 234건 중 32건에서 판정이 갈렸다. GPT-6 Sol은 기준 자료가 질문과 충돌한다고 본 판정 37건을 표시했다. 같은 문항의 반복 실행을 각각 센 수치다. 이 집계는 모델 판정이며, 불일치 사례 전체에 대한 사람 검토는 후속 과제다.

- `bird:22`의 #376과 #378 제출은 요청한 학교명과 응시자 수 528을 반환했다. 두 모델은 관련 추가 열을 허용했다.
- `bird:744`의 세 제출은 차이 163을 반환했다. 두 모델은 공식 단서의 뺄셈 방향으로 Marvel Comics에 163개가 더 있다는 뜻을 해석했다.
- `bird:1034`의 세 제출은 최고 평점으로 동률인 두 선수 ID를 반환했다. 두 모델은 정답으로 판정했다. GPT-6 Sol은 기준 SQL의 `LIMIT 1` 때문에 한 선수만 나온다는 충돌을 표시했다. 두 모델에는 최고 평점에 동률인 선수만 다시 조회한 결과를 함께 제공했다. [BIRD 이슈 #49](https://github.com/bird-bench/mini_dev/issues/49)

[문항별 판정과 집계](results.json)의 `cases`에는 기존 EX, 두 모델의 판정과 사용량, GPT-6 Sol의 판정 이유와 기준 충돌 표시가 있다. `summary`는 실행별 집계다. #376의 BIRD 50문항만 보면 EX 26건, GPT-6 Sol 39건, Jev 31건이 정답이다. 이 분모로 #378의 26건, 41건, 32건과 비교할 수 있다.

## 재현

[PR #373 평가기](https://github.com/jhpark324/Lang2SQL/tree/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark)의 커밋 `99d0bda27590cd1bd8660dc218844d0cc491baa8`을 별도 디렉터리에 체크아웃한다. 해당 디렉터리에서 `uv sync --locked --python 3.13.14 --extra benchmark`으로 환경을 준비하고 [데이터 배치 안내](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark/README.md#데이터-준비)에 따라 원본을 배치한다.

`EXPORTS` 디렉터리 아래에 세 PR의 `submissions.json`을 각각 저장한다. 실행별 커밋과 파일을 고정했다.

| 상대 경로 | 다운로드 |
|---|---|
| `374/submissions.json` | [#374](https://raw.githubusercontent.com/jhpark324/Lang2SQL/67cbdd108b4f938aa532f3b7520da425f6aff1bc/bench/results/sqlite-100/2026-12-06-master-02b2b3f/submissions.json) |
| `376/submissions.json` | [#376](https://raw.githubusercontent.com/jhpark324/Lang2SQL/070f5294dc6f2acfa5b2cb759d6e0a1705d3f3bb/bench/results/sqlite-100/2026-12-09-schema-samples/submissions.json) |
| `378/submissions.json` | [#378](https://raw.githubusercontent.com/jhpark324/Lang2SQL/2b9b4b5289e86cd95503cd34b5d998636c8b9642/bench/experiments/bird-column-notes/submissions.json) |

이 디렉터리에서 `EVALUATOR`에 평가기 경로, `DATA`에 원본 경로, `EXPORTS`에 다운로드 경로를 지정한다. 준비 단계는 제출 SQL을 읽기 전용 SQLite에서 다시 실행하고 공개 파일의 열 이름, 행 수, 결과표 해시를 대조한다. Spider는 공식 채점기가 선택한 원본 정답 CSV를 사용한다. #378은 BIRD만 사용하며, 이 문항의 데이터와 실행 옵션은 #373 매니페스트와 같다.

```bash
PY="$EVALUATOR/.venv/bin/python"
"$PY" prepare.py --evaluator "$EVALUATOR" --data "$DATA" --exports "$EXPORTS" --output inputs.json
"$PY" -m unittest discover -s .
```

판정 단계에는 `OPENAI_API_KEY`와 `TYPESAFE_API_KEY`를 환경변수로 전달한다. 두 변수가 있는 로컬 파일을 사용할 때는 `--env-file`에 그 경로를 지정한다. 아래 명령은 판정 API 호출을 시작한다. 같은 입력과 모델로 같은 출력 경로를 다시 지정하면 저장된 판정을 재사용한다.

```bash
"$PY" judge.py --inputs inputs.json --output evaluation.json
```

공통 채점 기준과 OpenAI 구조화 출력, Jev 이진 선택 요청은 [judge.py](judge.py)에 있다. 제출 SQL의 결과표가 클 때도 두 모델에 전체 행을 제공했다. 기준 SQL 충돌 표시는 근거를 설명하는 GPT-6 Sol만 기록한다. Jev는 정오를 선택한다.
