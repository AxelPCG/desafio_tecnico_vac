-- =============================================================================
-- DQL.sql - Data Query Language
-- Consultas para análise de dados no banco SICOOP
-- =============================================================================

-- =============================================================================
-- Consultas Básicas
-- =============================================================================

-- Listar todos os associados
SELECT * FROM associados;

-- Listar todas as contas
SELECT * FROM contas;

-- Listar todas as movimentações
SELECT * FROM movimentacoes;

-- =============================================================================
-- Consultas com Filtros
-- =============================================================================

-- Buscar associado por CPF
SELECT id, nome, sobrenome, email
FROM associados
WHERE cpf = '123.456.789-00';

-- Buscar contas de um tipo específico
SELECT c.*, a.nome, a.sobrenome
FROM contas c
JOIN associados a ON c.id_associado = a.id
WHERE c.tipo_conta = 'Corrente';

-- Movimentações de um período específico
SELECT *
FROM movimentacoes
WHERE data_movimento BETWEEN '2025-01-01' AND '2025-12-31';

-- =============================================================================
-- Consultas com Agregação
-- =============================================================================

-- Total de associados
SELECT COUNT(*) AS total_associados FROM associados;

-- Total de contas por tipo
SELECT tipo_conta, COUNT(*) AS quantidade
FROM contas
GROUP BY tipo_conta
ORDER BY quantidade DESC;

-- Saldo total por conta (soma das movimentações)
SELECT 
    c.id AS conta_id,
    c.numero_conta,
    a.nome || ' ' || a.sobrenome AS titular,
    COALESCE(SUM(m.valor), 0) AS saldo
FROM contas c
JOIN associados a ON c.id_associado = a.id
LEFT JOIN movimentacoes m ON m.id_conta = c.id
GROUP BY c.id, c.numero_conta, a.nome, a.sobrenome
ORDER BY saldo DESC;

-- Total movimentado por tipo de movimento
SELECT 
    tipo_movimento,
    COUNT(*) AS quantidade,
    SUM(valor) AS valor_total,
    AVG(valor) AS valor_medio
FROM movimentacoes
GROUP BY tipo_movimento
ORDER BY valor_total DESC;

-- =============================================================================
-- Consultas de Validação de Dados (Data Quality)
-- =============================================================================

-- Identificar movimentações com valores inconsistentes
-- (Créditos negativos ou Débitos positivos)
SELECT *
FROM movimentacoes
WHERE 
    (tipo_movimento IN ('Credito', 'PIX_Recebido') AND valor < 0)
    OR (tipo_movimento IN ('Debito', 'PIX_Enviado', 'Boleto') AND valor > 0);

-- Contas sem movimentações
SELECT c.*, a.nome, a.sobrenome
FROM contas c
JOIN associados a ON c.id_associado = a.id
LEFT JOIN movimentacoes m ON m.id_conta = c.id
WHERE m.id IS NULL;

-- Associados sem contas
SELECT a.*
FROM associados a
LEFT JOIN contas c ON c.id_associado = a.id
WHERE c.id IS NULL;

-- =============================================================================
-- Consultas Analíticas
-- =============================================================================

-- Ranking de associados por volume de movimentações
SELECT 
    a.id,
    a.nome || ' ' || a.sobrenome AS associado,
    COUNT(m.id) AS total_movimentacoes,
    COALESCE(SUM(ABS(m.valor)), 0) AS volume_total
FROM associados a
JOIN contas c ON c.id_associado = a.id
LEFT JOIN movimentacoes m ON m.id_conta = c.id
GROUP BY a.id, a.nome, a.sobrenome
ORDER BY volume_total DESC
LIMIT 10;

-- Movimentações por mês
SELECT 
    DATE_TRUNC('month', data_movimento) AS mes,
    COUNT(*) AS quantidade,
    SUM(valor) AS valor_total
FROM movimentacoes
GROUP BY DATE_TRUNC('month', data_movimento)
ORDER BY mes;

-- Distribuição de tipos de conta por faixa etária
SELECT 
    CASE 
        WHEN EXTRACT(YEAR FROM AGE(a.data_nascimento)) < 30 THEN 'Até 30 anos'
        WHEN EXTRACT(YEAR FROM AGE(a.data_nascimento)) < 50 THEN '30-49 anos'
        ELSE '50+ anos'
    END AS faixa_etaria,
    c.tipo_conta,
    COUNT(*) AS quantidade
FROM associados a
JOIN contas c ON c.id_associado = a.id
WHERE a.data_nascimento IS NOT NULL
GROUP BY faixa_etaria, c.tipo_conta
ORDER BY faixa_etaria, quantidade DESC;
