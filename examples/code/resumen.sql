WITH pedidos AS (
    SELECT cliente_id, total
    FROM raw.pedidos
    WHERE estado = 'entregado'
)
INSERT INTO analytics.resumen (pais, importe)
SELECT c.pais, SUM(p.total)
FROM pedidos p
JOIN raw.clientes c ON p.cliente_id = c.id
GROUP BY c.pais;
