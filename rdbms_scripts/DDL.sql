-- =============================================================================
-- DDL.sql - Data Definition Language
-- Estrutura do banco de dados SICOOP
-- =============================================================================

-- Remove tabelas existentes (ordem inversa devido às foreign keys)
DROP TABLE IF EXISTS movimentacoes;
DROP TABLE IF EXISTS contas;
DROP TABLE IF EXISTS associados;

-- =============================================================================
-- Tabela: associados
-- Armazena informações dos associados da cooperativa
-- =============================================================================
CREATE TABLE associados (
    id SERIAL PRIMARY KEY,
    nome VARCHAR(100) NOT NULL,
    sobrenome VARCHAR(100) NOT NULL,
    cpf VARCHAR(14) UNIQUE NOT NULL, -- Formato XXX.XXX.XXX-XX
    email VARCHAR(100),
    data_nascimento DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- Tabela: contas
-- Armazena as contas bancárias dos associados
-- =============================================================================
CREATE TABLE contas (
    id SERIAL PRIMARY KEY,
    id_associado INTEGER REFERENCES associados(id),
    tipo_conta VARCHAR(20) CHECK (
        tipo_conta IN ('Corrente', 'Poupanca', 'Investimento')
    ),
    agencia VARCHAR(10),
    numero_conta VARCHAR(20) UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- Tabela: movimentacoes
-- Armazena as movimentações financeiras das contas
-- =============================================================================
CREATE TABLE movimentacoes (
    id SERIAL PRIMARY KEY,
    id_conta INTEGER REFERENCES contas(id),
    tipo_movimento VARCHAR(20), -- Debito, Credito, PIX_Enviado, PIX_Recebido, Boleto
    valor DECIMAL(10, 2),
    data_movimento TIMESTAMP,
    descricao TEXT
);
