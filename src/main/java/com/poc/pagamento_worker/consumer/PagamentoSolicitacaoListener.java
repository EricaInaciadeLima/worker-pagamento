package com.poc.pagamento_worker.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.poc.pagamento_worker.IdempotencyService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public class PagamentoSolicitacaoListener {

    private static final Logger log = LoggerFactory.getLogger(PagamentoSolicitacaoListener.class);
    private  final ObjectMapper objectMapper;
    private final IdempotencyService idempotencyService;

    public PagamentoSolicitacaoListener(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
        this.objectMapper = new ObjectMapper();


    }

    @KafkaListener(topics = "payment.requested", groupId = "payment-worker")
    public void onPagamentoSolicitacao(ConsumerRecord<String, String> record) throws JsonProcessingException {
        JsonNode root =  objectMapper.readTree(record.value());
        if(!idempotencyService.tryAcquire(java.util.UUID.fromString(root.get("eventId").asText()))){
            System.out.println("Mensagem já processada, ignorando: " + root);
            return;
        } else {
            log.info("Enviar para aprovação de pagamento. " );
        }
        System.out.println("Mensagem recebida: " + root);
    }
}
