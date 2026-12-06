# SQLite 100문항 기준 점수 · 2026-12-06

Lang2SQL의 `master` 커밋 `02b2b3f`에서 `gpt-6-luna`가 BIRD Dev 25문항과 Spider 2.0-Lite SQLite 25문항을 맞혔다. 전체 점수는 **50/100 (50.0%)**이다. 고정된 표본에서 각 문항을 한 번씩 실행했다.

| 데이터셋 | 정답 | 최종 SQL 결과 불일치 | 최종 SQL 미제출 | 정확도 |
| --- | ---: | ---: | ---: | ---: |
| BIRD Dev | 25 | 20 | 5 | 25/50 (50.0%) |
| Spider 2.0-Lite SQLite | 25 | 19 | 6 | 25/50 (50.0%) |
| 전체 | 50 | 39 | 11 | 50/100 (50.0%) |

BIRD 난이도별 점수는 쉬움(`simple`) 11/17, 보통(`moderate`) 7/17, 어려움(`challenging`) 7/16이다. 최종 SQL을 제출하지 못한 11문항 중 6문항은 `ask_user`로 끝났고, 5문항은 문항당 8회 호출 예산을 소진했다.

다음 실험에서는 두 실행의 문항별 판정을 `bird:<question_id>` 또는 `spider:<instance_id>`로 연결해 정오가 바뀐 문항을 확인할 수 있다. [문항별 판정](grades.json) · [데이터셋·난이도별 집계](summary.json)

## 재현 조건

| 항목 | 이번 실행에서 사용한 값 |
| --- | --- |
| 제품 커밋 | `02b2b3f4264c982ca87b2e37f9a8c7ec697f7ab6` |
| 평가기 커밋 | `99d0bda27590cd1bd8660dc218844d0cc491baa8` (PR #373) |
| 매니페스트 SHA-256 | `7665ac3ad28bf4f4c7c3dbd65455120efcddcfeda28195d84fd04950b021f9ae` |
| 모델 | OpenAI Chat Completions `gpt-6-luna`, 추론 강도 `none`, 호출당 출력 최대 4,096토큰 |
| 하네스 | 제품 도구 12개, 문항별 빈 세션과 읽기 전용 SQLite, 최대 4문항 동시 실행 |
| 호출 한도 | 보조 모델 요청과 전송 재시도를 포함해 문항당 8회, 전체 800회 |
| 실행 환경 | Linux x86_64, CPython 3.13.14, SQLite 3.53.1 |
| 채점 | 최종 SQL의 실행 결과를 BIRD EX 또는 Spider 공식 `exec_result` 규칙으로 비교 |

두 커밋을 각각 체크아웃하고 평가기 디렉터리에서 실행한다. 제품 변경을 비교할 때는 같은 평가기와 매니페스트를 사용한다. [평가기 실행 명령과 데이터 준비](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite_benchmark/README.md) · [고정한 매니페스트](https://github.com/jhpark324/Lang2SQL/blob/99d0bda27590cd1bd8660dc218844d0cc491baa8/bench/sqlite-comparison-50x2.json)

## 실행 기록

답변 생성은 2026-12-06 08:19:31~08:23:04 UTC에 진행했다. API 요청 398회가 모두 응답을 받았다. 입력은 1,753,400토큰, 출력은 54,713토큰이었다. 제품 도구는 309회 호출했다. 응답에 기록된 모델 식별자는 모두 `gpt-6-luna`였고 `system_fingerprint` 값은 모두 비어 있었다.

저장된 최종 SQL을 같은 평가기로 오프라인 재채점했다. 원래 실행과 재채점에서 집계 JSON 1개, 문항별 JSON 1개, Spider 제출 CSV 44개의 SHA-256이 모두 일치했다.
