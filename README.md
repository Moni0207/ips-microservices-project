
# IPS Microservices Project

Tech Stack:
- Node.js
- Kafka
- PostgreSQL
- Docker
- Angular

Services:
- Intake Service
- Validation Service
- Notification Service

Flow:
Angular → Intake → Kafka → Validation → Kafka → Notification → DB

How to run:

1. docker compose up -d
2. cd intake-service && node index.js
3. cd validation-service && node index.js
4. cd notification-service && node index.js
5. cd angular-ui && ng serve

Angular:
http://localhost:4200
