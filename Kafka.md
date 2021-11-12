비동기 호출
1. TOPIC의 생성 : 연동하고자 하는 MS의 TOPIC을 사전 신청한다.
    - Outer Architecture 표준 참고
2. Producer Class의 작성
    - 생성된 TOPIC에 메시지를 발행할 수 있도록 Class를 작성한다.
3. Consumer Class의 작성
    - 메시지를 수신하는 MS에서 Kafka Listener를 작성한다.
    - TOPIC은 기본적으로 하나의 서버에서 구독할 수 있도록 Class 상단에 @ConditionalOnProperty를 선언한다.
4. 서비스 레이어에서 기 작성된 Producer Class를 호출한다.
![kafka1](https://user-images.githubusercontent.com/17232640/141400982-42d5f461-8431-4a0b-8a1c-6fd2859ac3c4.png)

Local Kafka 구성
서버 Kafka는 pub은 가능하지만, sub은 서버에서만 수행하며, Local에서 테스트가 필요시 docker로 Kafka를 구성하여 테스트를 수행
Local Kafka 구성은 Outer Architecture 표준 참고
![kafka2](https://user-images.githubusercontent.com/17232640/141400992-377da414-d8cb-4029-8724-0b5088d8484d.png)

1. Kafka 개요
1.1 카프카란?
카프카는 분산 메시징 시스템(distributed messaging system)으로, 대용량 데이터를 비동기로 처리하는 작업에 특화된 솔루션이다. 카프카는 크게 브로커(broker), 프로듀서(producer), 컨슈머(consumer) 세 가지 요소로 구성되며, 프로듀서가 발행한 메시지를 컨슈머가 구독하는 (pub/sub) 모델 기반으로 동작한다.
![image](https://user-images.githubusercontent.com/17232640/141402239-199cb8ac-6211-4fda-a01d-797f88cf84b5.png)

카프카 브로커는 토픽(topic)이라는 논리적인 단위로 메시지를 구분하여 관리한다. 전체적으로 프로듀서가 메시지를 생성하여 브로커에 전달하고(push) 브로커가 수신한 메시지를 토픽별로 분류하여 발행하면 해당 토픽을 구독하는 컨슈머가 메시지를 가져가는(pull) 구조이다.

1.2 기존 메시징 시스템과의 차이점
ActiveMQ, RabbitMQ 등 메시지 큐 솔루션들과 차이점은 아래와 같다.
당초 대용량 실시간 로그 처리를 위해 설계된 메시징 시스템이므로 기존 범용 메시징 시스템에 비해 TPS가 매우 우수하다. 단, 특화된 시스템이기 때문에 범용 메시징 시스템에서 제공하는 다양한 기능들은 제공되지 않는다.
분산 시스템을 기본으로 설계되었기 때문에, 기존 메시징 시스템에 비해 분산 및 복제 구성을 손쉽게 할 수 있다.
AMQP 프로토콜이나 JMS API를 사용하지 않고 단순한 메시지 헤더를 지닌 TCP기반의 프로토콜을 사용하므로 프로토콜에 의한 오버헤드가 낮다.
프로듀서가 브로커에게 다수의 메시지를 전송할 때 각 메시지를 개별적으로 전송해야 하는 기존 메시징 시스템과는 달리, 다수의 메시지를 배치(batch) 형태로 한번에 전달할 수 있어서 TCP/IP 왕복(round-trip) 횟수를 줄일 수 있다.
메시지를 메모리에 저장하는 기존 메시징 시스템과는 달리 카프카는 기본적으로 메시지를 파일 시스템에 저장한다.
파일 시스템에 메시지를 저장하기 때문에 별도의 설정을 하지 않아도 데이터의 영속성(durability)이 보장된다.
기존 메시징 시스템에서는 처리되지 않고 남아있는 메시지의 수가 많을 수록 시스템의 성능이 크게 감소하였으나, 카프카에서는 메시지를 파일 시스템에 저장하기 때문에 메시지를 많이 쌓아두어도 성능이 크게 감소하지 않는다. 또한 많은 메시지를 쌓아둘 수 있기 때문에, 실시간 처리뿐만 아니라 주기적인 배치 작업에 사용할 데이터를 쌓아두는 용도로도 사용할 수 있다.
컨슈머에 의해 처리된 메시지(acknowledged message)를 곧바로 삭제하는 기존 메시징 시스템과는 달리 처리된 메시지를 삭제하지 않고 파일 시스템에 그대로 두었다가 설정된 수명이 지나면 삭제한다. 처리된 메시지를 일정 기간동안 삭제하지 않기 때문에 메시지 처리 도중 문제가 발생하였거나 처리 로직이 변경되었을 경우 컨슈머가 메시지를 처음부터 재처리(rewind)할 수 있다.

1.3 카프카 사용 시 주의사항
프로젝트 진행 중 kafka sub 후 List<Dto>가 아닌 List<LinkedHashMap>으로 변환되어 List를 get할 수 없는 이슈 발생.
(error => class java.util.LinkedHashMap cannot be cast to ...)


해결방법)
ObjectMapper를 통해 타입을 맞춰준다.
ObjectMapper objectMapper = new ObjectMapper();
kakaoDtoList = objectMapper.convertValue(kakaoDtoList, new TypeReference<List<KakaoDto>>(){});


호출 시 이상 없었으나 Date 컬럼에서 문제가 발생
Caused by: com.fasterxml.jackson.databind.exc.InvalidFormatException: Cannot deserialize value of type `java.util.Date` from String "2021-10-22 15:11:49": expected format "yyyy-MM-dd'T'HH:mm:ss" at [Source: UNKNOWN; line: -1, column: -1] (through reference chain: java.util.ArrayList[0]->cj.bts.cm.alm.domains.kakao.dto.KakaoDto["kakaoReceiverDto"]->cj.bts.cm.alm.domains.kakao.dto.KakaoReceiverDto["sendDt"])
검색 후 @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss")으로도 해결불가



해결방법)
위에서 ObjectMapper를 사용 시 new 를 사용해 default 객체가 생성되어 serialize, deserialize가 default 메소드로 작동해 생기는 문제로
kafka에서 overriding 된 메소드를 사용하기위해 빈 객체 생성

@Autowired
private ObjectMapper objectMapper;
date타입도 정상적으로 작동
