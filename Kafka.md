비동기 호출
1. TOPIC의 생성 : 연동하고자 하는 MS의 TOPIC을 사전 신청한다.
    - Outer Architecture 표준 참고
2. Producer Class의 작성
    - 생성된 TOPIC에 메시지를 발행할 수 있도록 Class를 작성한다.
3. Consumer Class의 작성
    - 메시지를 수신하는 MS에서 Kafka Listener를 작성한다.
    - TOPIC은 기본적으로 하나의 서버에서 구독할 수 있도록 Class 상단에 @ConditionalOnProperty를 선언한다.
4. 서비스 레이어에서 기 작성된 Producer Class를 호출한다.
![](C:\Users\CJ\Desktop\kafka1.png)

Local Kafka 구성
서버 Kafka는 pub은 가능하지만, sub은 서버에서만 수행하며, Local에서 테스트가 필요시 docker로 Kafka를 구성하여 테스트를 수행
Local Kafka 구성은 Outer Architecture 표준 참고