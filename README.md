project-root/
│
├── data_generator/      # Scripts para criar dados fake (Source 1)
├── docker-compose.yml   # Postgres, MongoDB, Jupyter/Spark
├── etl/                 # Código PySpark
│   ├── jobs/            # Scripts de ingestão e transformação
│   ├── tests/           # Testes unitários 
│   └── utils/           # Funções auxiliares (logs, conexões)
├── notebooks/           # Para exploração e Dashboard bônus [cite: 19]
├── README.md            # Documentação técnica [cite: 21]
└── requirements.txt     # Dependências Python