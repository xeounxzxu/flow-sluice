# FlowSluice 기술 설계서

버전 v0.1 · 대상 릴리스 0.1.0

FlowSluice는 이벤트 기반 애플리케이션의 메시지 소비를 토픽 단위로 멈추고 다시 여는 라이브러리입니다. 소비를 멈춰도 진행 위치(offset)는 그대로 남고, 재개하면 멈춘 지점부터 이어서 처리합니다. 이 문서는 0.1.0에서 구현한 설계와 이후 릴리스의 방향을 설명합니다.

## 1. 목표

- 운영자가 DB 값 하나로 특정 컨슈머 그룹의 특정 토픽 소비를 멈추고 재개합니다.
- 멈춘 동안 offset을 옮기지 않으며, 재개 후 메시지를 빠뜨리거나 다시 처리하지 않습니다.
- 기존 `@KafkaListener` 코드를 고치지 않습니다. 의존성 추가와 설정만으로 동작합니다.
- Core는 특정 브로커에 의존하지 않습니다. 브로커별 동작은 어댑터가 담당합니다.

## 2. 비목표 (0.1.0)

- 관리 REST API, 대시보드, CLI는 0.2.0 이후에 제공합니다.
- 메시지 단위 필터링이나 지연 재처리는 다루지 않습니다. FlowSluice는 소비 흐름만 제어합니다.
- 인스턴스별 개별 제어는 하지 않습니다. 정책은 컨슈머 그룹 전체에 적용됩니다.

## 3. 용어

| 용어 | 의미 |
| --- | --- |
| Target | 제어 단위. `(consumer group, destination)` 쌍입니다. Kafka에서는 destination이 토픽입니다. |
| Desired state | 운영자가 요청한 상태. `RUNNING` 또는 `PAUSED`이며 정책 저장소에 저장합니다. |
| Observed state | 인스턴스에서 실제로 관찰한 상태. `RUNNING`, `PAUSING`, `PAUSED`, `RESUMING`, `UNASSIGNED` 중 하나입니다. |
| Policy | Target 하나에 대한 저장된 결정. 상태, 버전, 변경자, 사유, 변경 시각을 담습니다. |
| Reconcile | 저장소를 읽고 어댑터가 원하는 상태로 수렴하게 하는 한 번의 처리입니다. |

## 4. 아키텍처

```
          Java API (FlowSluice)          관리 REST API (0.2.0)
                     \                      /
                  ┌────────────────────────────┐
                  │       FlowSluice Core       │
                  │ Policy · State · Reconciler │
                  └──────┬───────────────┬─────┘
             PolicyStore SPI       ConsumerAdapter SPI
              │        │             │        │        │
            JDBC   Redis(예정)     Kafka  RabbitMQ  Pulsar
                                          (예정)    (예정)
```

Core는 두 SPI만 압니다. `PolicyStore`는 결정을 저장하고 읽습니다. `ConsumerAdapter`는 결정을 브로커 클라이언트에 반영합니다.

## 5. 모듈 구조

| 모듈 | 역할 | 의존성 |
| --- | --- | --- |
| `flowsluice-core` | 도메인 모델, SPI, `FlowSluice` 진입점과 reconcile 루프, `InMemoryPolicyStore` | slf4j |
| `flowsluice-store-jdbc` | `JdbcPolicyStore`. 표준 SQL과 순수 JDBC로 작성 | core |
| `flowsluice-kafka` | `KafkaConsumerAdapter`. Spring Kafka 리스너 컨테이너 제어 | core, spring-kafka |
| `flowsluice-spring-boot-starter-kafka` | 자동 구성과 `flowsluice.*` 설정 | 위 모듈 전체, spring-boot-autoconfigure |

새 브로커는 `flowsluice-<broker>` 모듈과 스타터를 추가하는 방식으로 확장합니다. Core는 바뀌지 않습니다.

## 6. 도메인 모델

```java
record ConsumptionTarget(String group, String destination)
enum DesiredState { RUNNING, PAUSED }
enum ObservedState { RUNNING, PAUSING, PAUSED, RESUMING, UNASSIGNED }
record ConsumptionPolicy(ConsumptionTarget target, DesiredState desiredState, long version,
                         Instant updatedAt, String updatedBy, String reason)
record TargetStatus(ConsumptionTarget target, DesiredState desired, ObservedState observed,
                    Optional<ConsumptionPolicy> policy)
```

그룹을 Target에 포함하는 이유는 여러 그룹이 같은 토픽을 읽기 때문입니다. 한 그룹을 멈춰도 다른 그룹은 계속 소비해야 합니다.

## 7. DB 테이블

```sql
CREATE TABLE IF NOT EXISTS flowsluice_policy (
    consumer_group VARCHAR(255)  NOT NULL,
    destination    VARCHAR(255)  NOT NULL,
    desired_state  VARCHAR(16)   NOT NULL,   -- RUNNING | PAUSED
    version        BIGINT        NOT NULL,   -- 쓸 때마다 1 증가
    updated_at     TIMESTAMP     NOT NULL,   -- UTC
    updated_by     VARCHAR(255),
    reason         VARCHAR(1024),
    PRIMARY KEY (consumer_group, destination)
);
```

- 행이 없는 Target은 `flowsluice.default-state`(기본 `RUNNING`)를 따릅니다.
- 운영자는 SQL로 직접 값을 바꿀 수 있습니다. `desired_state`는 대소문자를 구분하지 않습니다.
- 알 수 없는 값(예: `STOPPED`)이 있으면 그 읽기 전체를 실패로 처리합니다. 이때 각 인스턴스는 마지막으로 알던 상태를 유지합니다(12절).
- 테이블 이름은 `flowsluice.jdbc.table`로 바꿉니다. 시작 시 자동 생성은 `flowsluice.jdbc.initialize-schema`로 끕니다.

## 8. 상태 머신

Desired state는 두 값뿐이며 어느 쪽으로든 바로 바뀝니다. Observed state는 클라이언트가 비동기로 반영하는 동안의 차이를 드러냅니다.

```
              pause 요청                  클라이언트 반영
   RUNNING ───────────────▶ PAUSING ───────────────▶ PAUSED
      ▲                                                 │
      │      클라이언트 반영                 resume 요청  │
      └──────────────────── RESUMING ◀─────────────────┘

   할당된 파티션이 없으면 어느 상태에서든 UNASSIGNED
```

Kafka 어댑터는 Target의 토픽 중 이 인스턴스에 할당된 파티션을 셉니다. Desired가 `PAUSED`일 때 모두 멈췄으면 `PAUSED`, 아니면 `PAUSING`입니다. Desired가 `RUNNING`일 때 멈춘 파티션이 없으면 `RUNNING`, 남아 있으면 `RESUMING`입니다.

## 9. Core 인터페이스

```java
public interface PolicyStore {
    Map<ConsumptionTarget, ConsumptionPolicy> findAll(Collection<ConsumptionTarget> targets);
    ConsumptionPolicy save(ConsumptionTarget target, DesiredState state, String updatedBy, String reason);
}

public interface ConsumerAdapter {
    Set<ConsumptionTarget> targets();
    void converge(Map<ConsumptionTarget, DesiredState> desired);   // 멱등
    Map<ConsumptionTarget, ObservedState> observe();
}

public final class FlowSluice {
    ConsumptionPolicy pause(ConsumptionTarget target, String updatedBy, String reason);
    ConsumptionPolicy resume(ConsumptionTarget target, String updatedBy, String reason);
    List<TargetStatus> status();
    void reconcile();
}
```

`converge`는 매번 관리 대상 전체의 원하는 상태를 받습니다. 같은 입력을 두 번 받으면 두 번째에는 아무것도 바뀌지 않아야 합니다.

## 10. Reconcile 루프

루프는 level-triggered 방식입니다. 이벤트를 전달하지 않고 매 주기마다 전체 상태를 다시 읽습니다.

1. `PolicyStore.findAll`로 관리 대상 전체의 정책을 읽습니다.
2. 정책이 없는 Target은 기본 상태를 씁니다.
3. 각 어댑터에 자기 Target의 원하는 상태를 넘깁니다.

주기는 `flowsluice.poll-interval`(기본 1초)입니다. 주기를 놓치거나 인스턴스가 재시작되어도 다음 주기에 맞춰집니다. `pause`와 `resume`은 저장 직후 현재 인스턴스에서 즉시 reconcile을 한 번 실행합니다. 다른 인스턴스는 다음 주기에 반영합니다.

## 11. Spring Kafka 연동

`KafkaConsumerAdapter`는 `KafkaListenerEndpointRegistry`에서 리스너 id로 컨테이너를 찾습니다. 사용자는 `@KafkaListener`에 `id`만 지정하면 됩니다.

- **파티션 단위 제어.** 토픽을 멈춘다는 것은 그 토픽의 파티션마다 `pausePartition`을 요청한다는 뜻입니다. 컨테이너 전체를 멈추지 않으므로 같은 리스너의 다른 토픽은 계속 흐릅니다.
- **동시성 컨테이너.** `ConcurrentMessageListenerContainer`는 스레드마다 자식 컨테이너를 둡니다. 어댑터는 모든 자식에 요청을 넣습니다.
- **시작 순서.** 자동 구성의 `SmartLifecycle`은 리스너 컨테이너보다 한 단계 먼저 시작합니다. 이 단계에서 바인딩을 검증하고, 토픽 메타데이터를 읽고, 첫 reconcile을 실행합니다.
- **바인딩 검증.** 없는 리스너 id나 리스너가 구독하지 않는 토픽을 설정하면 애플리케이션 시작이 실패합니다.

## 12. Offset 보존

Kafka의 `pause`는 fetch만 멈춥니다. 컨슈머는 계속 poll하고 heartbeat를 보내므로 그룹에 남아 있고 리밸런싱도 일어나지 않습니다.

- 멈춘 파티션의 position과 committed offset은 움직이지 않습니다.
- 이미 가져왔지만 전달하지 않은 레코드는 클라이언트가 버리고, 재개 후 같은 위치에서 다시 가져옵니다.
- 멈추기 직전까지 처리한 레코드는 Spring Kafka의 기존 AckMode에 따라 커밋됩니다. FlowSluice는 커밋 방식을 바꾸지 않습니다.

통합 테스트는 멈춘 토픽에 보낸 레코드 30건이 재개 후 중복 없이 정확히 30건 전달되는지 확인합니다.

## 13. 리밸런싱 대응

리밸런싱이나 컨테이너 재시작으로 멈춘 토픽의 파티션이 새 컨슈머에 할당될 수 있습니다. 이를 다음 reconcile까지 기다리면 그 사이 레코드가 흘러갑니다. 어댑터는 세 겹으로 막습니다.

1. **할당 전 요청.** 멈춘 토픽은 알려진 모든 파티션에 대해, 할당 여부와 관계없이 모든 자식 컨테이너에 pause를 요청합니다. Spring Kafka는 할당 콜백 안에서 요청된 파티션을 즉시 멈춥니다. 따라서 리밸런싱을 일으킨 poll도 그 파티션의 레코드를 반환하지 않습니다.
2. **컨슈머 시작 시 재요청.** Spring Kafka는 시작할 때마다 자식 컨테이너를 새로 만들며, 새 자식에는 요청이 없습니다. 어댑터는 컨슈머 스레드가 첫 poll 전에 발행하는 `ConsumerStartingEvent`를 받아 요청을 다시 넣습니다.
3. **새 파티션 학습.** 파티션 목록은 시작 시 `KafkaAdmin`으로 읽습니다. 런타임에 파티션이 늘면 리밸런스 리스너가 그 파티션을 배우고 다음 poll 전에 멈춥니다. 이 경우에만 최대 한 번의 poll만큼 레코드가 전달될 수 있습니다.

기존 `ConsumerRebalanceListener`가 있으면 어댑터가 감싸서 그대로 호출합니다.

## 14. 분산 환경

모든 인스턴스는 같은 정책 테이블을 읽습니다. 한 인스턴스에서 `pause`를 호출하면 다른 인스턴스는 최대 `poll-interval` 안에 같은 상태가 됩니다.

- 쓰기는 `UPDATE` 후 행이 없으면 `INSERT`합니다. 두 인스턴스가 동시에 처음 쓰면 한쪽 `INSERT`가 키 충돌로 실패하고, 실패한 쪽은 `UPDATE`를 다시 실행합니다. 마지막 쓰기가 이깁니다.
- `version`은 쓸 때마다 증가하므로 두 결정을 구분할 수 있습니다. 0.2.0에서는 이를 이용한 낙관적 잠금과 인스턴스별 관찰 상태 보고를 추가합니다.

## 15. 장애 대응

| 상황 | 동작 |
| --- | --- |
| 실행 중 DB 장애 | 마지막으로 알던 상태를 유지합니다. 멈춘 토픽이 DB 장애 때문에 다시 흐르는 일은 없습니다. 경고 로그를 남깁니다. |
| 시작 시 DB 장애 | 기본 상태(`default-state`)를 씁니다. 장애 중 시작할 때 소비를 막으려면 `default-state: paused`로 설정합니다. |
| 잘못된 `desired_state` 값 | 읽기 실패로 처리하고 마지막 상태를 유지합니다. |
| 토픽 메타데이터 조회 실패 | 파티션을 할당에서 학습합니다. 13절 3번의 한 poll 창이 생깁니다. |
| reconcile 중 예외 | 로그를 남기고 다음 주기에 다시 시도합니다. |

## 16. 설정

```yaml
flowsluice:
  enabled: true              # false면 자동 구성을 끕니다
  store: jdbc                # jdbc | memory
  poll-interval: 1s
  default-state: running     # running | paused
  jdbc:
    table: flowsluice_policy
    initialize-schema: true
  kafka:
    bindings:
      - listener-id: eventConsumer   # @KafkaListener(id = ...)
        group-id: event-group        # 정책 테이블의 consumer_group
        destinations: [topic-a, topic-b, topic-c]
```

`store: jdbc`는 애플리케이션의 `DataSource` 빈을 씁니다. 직접 만든 `PolicyStore` 빈이 있으면 그것을 씁니다.

## 17. 확장 지점

- **새 저장소.** `PolicyStore`를 구현해 빈으로 등록합니다. Redis 저장소는 1.x에서 제공할 예정입니다.
- **새 브로커.** `ConsumerAdapter`를 구현합니다. 어댑터는 원하는 상태를 기억해야 하며, 나중에 할당되거나 연결되는 채널도 올바른 상태로 시작해야 합니다.

## 18. 통합 테스트 계획

| 범위 | 테스트 | 환경 |
| --- | --- | --- |
| Core | 기본 상태, pause/resume 반영, 다른 인스턴스의 쓰기 반영, DB 장애 시 상태 유지 | 단위 |
| JDBC | 버전 증가, 그룹별 조회, 수동 수정 값 읽기, 잘못된 값 거부 | H2, PostgreSQL(Testcontainers) |
| Kafka | 토픽 하나만 멈추고 다른 토픽은 흐름, 재개 후 누락·중복 없음 | Embedded Kafka, 파티션 3, 동시성 3 |
| Kafka | 멈춘 상태로 컨테이너 시작 시 레코드가 전달되지 않음 | Embedded Kafka, 동시성 2 |

PostgreSQL 테스트는 Docker가 없으면 건너뜁니다. CI에서는 항상 실행됩니다. 리밸런싱 테스트는 컨슈머 시작 훅을 끄면 실패하는 것을 확인했습니다.

향후 추가할 테스트는 다음과 같습니다.

- 두 애플리케이션 인스턴스 간 전파
- 실행 중 파티션 증설
- MySQL 호환성
- Spring Boot와 Spring Kafka의 지원 버전 매트릭스

## 19. 초기 GitHub 이슈

1. 다중 인스턴스 전파 통합 테스트 (Testcontainers Kafka 2노드)
2. 인스턴스별 관찰 상태 보고 테이블과 `status` 집계
3. `version` 기반 낙관적 잠금 (`save(expectedVersion)`)
4. 관리 REST API (`GET/PUT /flowsluice/targets/{group}/{destination}`)
5. Micrometer 지표: Target별 desired/observed gauge, reconcile 지연과 실패 counter
6. 정책 변경 감사 로그 테이블
7. 리스너 id 대신 컨테이너 빈 이름 지원
8. MySQL, MariaDB 호환성 테스트
9. Maven Central 배포 파이프라인과 서명
10. 샘플 애플리케이션 모듈

## 20. 릴리스 로드맵

| 버전 | 범위 |
| --- | --- |
| 0.1.0 | DB 플래그 제어, 토픽별 pause/resume, offset 보존, Spring Boot 스타터 (이 문서) |
| 0.2.0 | 다중 인스턴스 상태 확인, 충돌 방지, 관리 REST API |
| 0.3.0 | 관리 대시보드, 감사 로그, 모니터링, CLI |
| 1.0.0 | 공개 API 안정화, 호환성 검증, Maven Central 배포 |
| 1.x | RabbitMQ, Pulsar, Redis Streams 어댑터, Redis 저장소 |
