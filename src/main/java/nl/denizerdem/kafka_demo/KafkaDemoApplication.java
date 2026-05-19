package nl.denizerdem.kafka_demo;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication
public class KafkaDemoApplication {
	Logger logger = LoggerFactory.getLogger(KafkaDemoApplication.class);

	static void main(String[] args) {
		SpringApplication.run(KafkaDemoApplication.class, args);
	}

	// Spring Boot picks up any NewTopic beans and hands them to a KafkaAdmin, which on startup asks the broker to create them.
	// The admin client uses an idempotent "create if not exists" call under the hood, so if greetings already exists,
	// the broker just shrugs and moves on.
	@Bean
	NewTopic newTopic() {
		return TopicBuilder.name("greetings")
				.partitions(2)
				.replicas(1)
				.build();
	}

	@Bean
	ApplicationRunner runner(KafkaTemplate<String, String> template) {
		return args -> template.send("greetings", "Hello, Spring for Apache Kafka!");
	}

	@KafkaListener(topics = "greetings", groupId = "demo")
	public void listen(String message) {
		logger.info("got: {}", message);
	}

}
