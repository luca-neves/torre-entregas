-- Trava do job: qualquer regra quebrada derruba a execução com o nome da regra.
use catalog identifier(:catalogo);
use schema identifier(:esquema);

select assert_true((select count(*) from ouro_pedido) = (select count(*) from bronze_pedidos), 'ouro perdeu ou duplicou pedido');
select assert_true((select count(*) - count(distinct id_pedido) from ouro_pedido) = 0, 'pedido repetido');
select assert_true((select count(*) from prata_pedido where situacao is null or cidade is null or criado_utc is null) = 0, 'pedido sem situação, cidade ou horário');
select assert_true((select max(abs(min_cozinha + min_espera + min_rua - min_ciclo)) from ouro_pedido where situacao_tempo = 'Válido') < 0.001, 'etapas não somam o ciclo');
select assert_true((select avg(if(abs(min_ciclo - ciclo_publicado) < 0.1, 1, 0)) from ouro_pedido where situacao_tempo = 'Válido' and ciclo_publicado is not null) > 0.999, 'ciclo não bate com o publicado na base');
select assert_true((select avg(if(atrasado, 1, 0)) from ouro_pedido where atrasado is not null) between 0.095 and 0.101, 'a régua dos 90% deveria marcar cerca de 10%');
select assert_true((select count(*) from ouro_pedido where atrasado and etapa_atraso is null) = 0, 'atraso sem etapa');
select assert_true((select sum(pedidos) from ouro_loja) = (select count(*) from ouro_pedido), 'lojas não somam o total');
