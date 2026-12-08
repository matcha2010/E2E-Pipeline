# PoC brief: POC-077 GenAI claims summarisation
owner: M902 (Rohan Desai, PoC lead)
assignee: E3003
start: 2026-12-14
demo_deadline: 2027-01-29
current_stack: Java, Spring Boot, Kafka, PostgreSQL
target_stack: Amazon Bedrock, Lambda, Step Functions, Vector database (OpenSearch vector), Python, Prompt engineering, LangGraph

## Goal
Summarise long insurance claim files into adjuster-ready briefs using Amazon Bedrock with a serverless RAG pipeline.

## Deliverables
- Working demo on 50 anonymised claims with faithfulness >= 0.85
- Architecture note covering security, PII masking and cost per claim
- Go / no-go recommendation for the claims leadership
