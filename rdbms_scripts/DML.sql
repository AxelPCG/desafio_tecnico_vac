-- =============================================================================
-- DML.sql - Data Manipulation Language
-- Exemplos de comandos para manipulação de dados no banco SICOOP
-- =============================================================================

-- =============================================================================
-- INSERT - Inserção de Associados
-- =============================================================================
INSERT INTO associados (nome, sobrenome, cpf, email, data_nascimento)
VALUES ('João', 'Silva', '123.456.789-00', 'joao.silva@email.com', '1990-05-15');

INSERT INTO associados (nome, sobrenome, cpf, email, data_nascimento)
VALUES ('Maria', 'Santos', '987.654.321-00', 'maria.santos@email.com', '1985-10-20');

-- =============================================================================
-- INSERT - Inserção de Contas
-- =============================================================================
INSERT INTO contas (id_associado, tipo_conta, agencia, numero_conta)
VALUES (1, 'Corrente', '1234', '12345-6');

INSERT INTO contas (id_associado, tipo_conta, agencia, numero_conta)
VALUES (1, 'Poupanca', '1234', '12345-7');

INSERT INTO contas (id_associado, tipo_conta, agencia, numero_conta)
VALUES (2, 'Investimento', '5678', '67890-1');

-- =============================================================================
-- INSERT - Inserção de Movimentações
-- =============================================================================
INSERT INTO movimentacoes (id_conta, tipo_movimento, valor, data_movimento, descricao)
VALUES (1, 'Credito', 1500.00, '2025-01-10 10:30:00', 'Transacao referente a Credito');

INSERT INTO movimentacoes (id_conta, tipo_movimento, valor, data_movimento, descricao)
VALUES (1, 'Debito', -250.50, '2025-01-11 14:45:00', 'Transacao referente a Debito');

INSERT INTO movimentacoes (id_conta, tipo_movimento, valor, data_movimento, descricao)
VALUES (1, 'PIX_Enviado', -100.00, '2025-01-12 09:15:00', 'Transacao referente a PIX_Enviado');

INSERT INTO movimentacoes (id_conta, tipo_movimento, valor, data_movimento, descricao)
VALUES (2, 'PIX_Recebido', 500.00, '2025-01-12 09:16:00', 'Transacao referente a PIX_Recebido');

INSERT INTO movimentacoes (id_conta, tipo_movimento, valor, data_movimento, descricao)
VALUES (3, 'Boleto', -89.90, '2025-01-13 16:00:00', 'Transacao referente a Boleto');

-- =============================================================================
-- UPDATE - Atualização de Dados
-- =============================================================================
-- Atualizar email de um associado
UPDATE associados
SET email = 'joao.silva.novo@email.com'
WHERE cpf = '123.456.789-00';

-- Atualizar tipo de conta
UPDATE contas
SET tipo_conta = 'Corrente'
WHERE id = 3;

-- =============================================================================
-- DELETE - Remoção de Dados
-- =============================================================================
-- Remover movimentação específica
DELETE FROM movimentacoes
WHERE id = 5;

-- Remover todas as movimentações de uma conta
DELETE FROM movimentacoes
WHERE id_conta = 2;
