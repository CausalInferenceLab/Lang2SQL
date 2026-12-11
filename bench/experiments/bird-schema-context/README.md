# BIRD 오답 6문항의 스키마 설명 실험

[PR #378](https://github.com/CausalInferenceLab/Lang2SQL/pull/378)의 BIRD Dev 실행에서 SQL을 제출했고, EX와 GPT-6 Sol에서 모두 오답인 문항 6개를 고정했다. 대상은 `bird:2`, `317`, `398`, `446`, `897`, `1520`이다. 당시 SQL이 없었던 `bird:148`은 표본에서 제외했다. [선정 근거인 PR #380 판정](https://github.com/jhpark324/Lang2SQL/blob/0cd13eefffd34d52069a32eee2f5d48b5af7f8f6/bench/experiments/semantic-sql-eval/results.json)

| 조건 | 최초 시스템 메시지 | `explore_schema` 상세 응답 |
| --- | --- | --- |
| `baseline` | 기존 테이블 이름 목록 | 기존 BIRD 열 설명과 최대 3개 샘플 행 |
| `lookup` | 기존 테이블 이름 목록 | 기존 응답에 [작성한 설명](notes.json)을 추가 |
| `early` | 기존 목록에 같은 설명을 추가 | `lookup`과 같은 상세 응답 |

작성자가 고정된 SQLite의 테이블·열·값 형식을 확인해 설명을 작성했다. 설명은 사람이 제공한 실험 입력이며, 자동 생성 품질은 별도 검증 대상이다. 원본 BIRD 문항, 단서, SQLite 데이터는 그대로 사용한다. 첫 메시지에 원본 데이터 행을 추가하는 조건은 없다. `early`에서는 처음부터 시스템 메시지에 설명이 있고, 이후 턴에도 같은 메시지를 유지한다.

문항당 각 조건을 3회 실행한다. 6문항 × 3조건 × 3회로 총 54회다. 순서는 seed `1520`으로 반복마다 섞었다. 각 실행은 빈 세션, `gpt-6-luna`, 모델 요청 최대 8회, 읽기 전용 SQLite, 동시 실행 4개를 사용한다. BIRD 기준 SQL과 EX 구현은 #378과 같다. GPT-6 Sol과 Jev 1.14는 #380과 같은 채점 기준과 요청 코드로 별도 판정한다. 판정 입력은 동일한 질문과 공식 단서, 제출 SQL과 결과표, 기준 SQL과 결과표다. 기존 EX와 실험 조건은 판정 후 결과에서 연결한다.

## 결과

| 조건 | SQL 제출 | BIRD EX | GPT-6 Sol | Jev |
| --- | ---: | ---: | ---: | ---: |
| 기준 | 15/18 | 1/18 | 2/18 | 1/18 |
| 상세 조회 시 보강 | 18/18 | 2/18 | 4/18 | 4/18 |
| 첫 요청부터 보강 | 18/18 | 0/18 | 5/18 | 2/18 |

조건별 분모는 미제출을 포함한 18회다. 제출 SQL 51건 모두에 Sol과 Jev 판정이 있다. 아래는 문항별 정답 수다. 셀의 순서는 EX / Sol / Jev이며, 지표별 분모는 3회다.

| 문항 | 기준 | 상세 조회 시 보강 | 첫 요청부터 보강 |
| --- | ---: | ---: | ---: |
| `bird:2` | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| `bird:317` | 1 / 1 / 1 | 2 / 2 / 2 | 0 / 0 / 0 |
| `bird:398` | 0 / 1 / 0 | 0 / 0 / 0 | 0 / 2 / 0 |
| `bird:446` | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| `bird:897` | 0 / 0 / 0 | 0 / 2 / 2 | 0 / 1 / 0 |
| `bird:1520` | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 2 / 2 |

- **`bird:1520`의 테이블 선택이 달라졌다.** 기준과 상세 조회 조건은 `yearmonth`를 0/3회 탐색·사용했다. 첫 요청 조건에서는 3/3회 첫 상세 조회에 포함했고 최종 SQL에 사용했다. 그중 2회는 두 고객의 1월 지출 4,084.90과 24,953.81을 반환했다. 두 제출은 고객 ID 열이 없어 EX에서 0점을 받았으며 Sol과 Jev 모두 정답으로 판정했다. 나머지 1회는 고객을 한 명만 반환했다.
- **의미 판정도 갈렸다.** `bird:398`의 첫 요청 조건에서 Sol이 정답으로 판단한 2건은 단서가 지정한 `manaCost` 대신 `convertedManaCost`를 합산했다. Sol은 기호가 있는 비용을 같은 숫자로 환산할 수 있다고 해석했다. Jev와 EX는 두 건 모두 오답이었다.
- #378에서 이미 실패한 6문항을 골랐고 사람이 설명을 작성했다. 관측 결과의 범위는 이 문항, 두 평가 모델, 각 조건에서 반복한 세 실행이다.

첫 요청 54건의 원문 질문과 도구 명세를 대조했다. 계획한 설명 블록을 빼면 같은 문항의 시스템 메시지가 일치했다. 저장 SQL로 EX와 의미 판정 입력을 두 번 생성해 바이트 단위로 일치했다.

## 재현

아래 세 커밋을 각각 체크아웃한다.

- 평가기 `45922168eaf34515600a067d4a062cd64e54fdde`. [#378 평가기](https://github.com/jhpark324/Lang2SQL/commit/45922168eaf34515600a067d4a062cd64e54fdde)
- 제품 `9047b954761bd9fd0ccbba1e063e9d886e7d0a3f`. [#378 제품](https://github.com/jhpark324/Lang2SQL/commit/9047b954761bd9fd0ccbba1e063e9d886e7d0a3f)
- 의미 채점 `0cd13eefffd34d52069a32eee2f5d48b5af7f8f6`. [#380 판정 코드](https://github.com/jhpark324/Lang2SQL/tree/0cd13eefffd34d52069a32eee2f5d48b5af7f8f6/bench/experiments/semantic-sql-eval)

평가기 디렉터리에서 `uv sync --locked --python 3.13.14 --extra benchmark`를 실행한다. #378과 같은 [원본 DB와 공식 열 설명 압축 파일](https://github.com/jhpark324/Lang2SQL/blob/2b9b4b5289e86cd95503cd34b5d998636c8b9642/bench/experiments/bird-column-notes/README.md#재현)을 사용한다. 명령은 이 디렉터리에서 실행한다. `JUDGE`는 #380 체크아웃의 `bench/experiments/semantic-sql-eval` 디렉터리다. `DATA`는 원본 데이터 경로이고, `NOTES_ARCHIVE`는 BIRD의 `dev_databases.zip`이다. `RUN`은 새 실행 디렉터리다.

```bash
PY="$EVALUATOR/.venv/bin/python"
inputs=(--evaluator "$EVALUATOR" --product "$PRODUCT" --judge "$JUDGE" \
        --data "$DATA" --notes-archive "$NOTES_ARCHIVE")
"$PY" run.py check "${inputs[@]}"
"$PY" run.py run "${inputs[@]}" --run "$RUN"
"$PY" run.py export "${inputs[@]}" --run "$RUN" --output "$RUN/inputs.json"
"$PY" "$JUDGE/judge.py" \
    --inputs "$RUN/inputs.json" --output "$RUN/results.json"
```

`check`는 모의 응답으로 실제 도구를 호출해 설명이 정해진 시점에 들어가는지 확인한다. `run`에는 `OPENAI_API_KEY`가 필요하다. `export`는 저장 SQL을 다시 실행해 EX와 두 판정 모델의 입력을 만든다. 의미 판정에는 `OPENAI_API_KEY`와 `TYPESAFE_API_KEY`가 필요하다.

공개 [문항별 판정](results.json)에는 실행·반복별 정오와 이유, API 요청 수, 첫 상세 조회 대상, 그리고 `bird:1520`의 `yearmonth` 탐색·사용 여부가 담겨 있다. 아래 명령은 모델 API나 DB 없이 공개 집계를 다시 계산한다.

```bash
python3 summarize.py results.json
```
