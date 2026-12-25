-- Régua do atraso e pedido avaliado.
-- A base não traz o prazo prometido. "Atrasado" aqui é o pedido que passou do tempo em que 90% dos parecidos terminam:
-- mesma cidade, mesmo segmento e mesma faixa de hora.
use catalog identifier(:catalogo);
use schema identifier(:esquema);

create or replace table ouro_regua as
select cidade, segmento, faixa_horaria,
       count(*)                          as pedidos,
       percentile(min_ciclo, 0.9)        as limite_min,
       percentile(min_ciclo, 0.5)        as tipico_ciclo,
       percentile(min_cozinha, 0.5)      as tipico_cozinha,
       percentile(min_espera, 0.5)       as tipico_espera,
       percentile(min_rua, 0.5)          as tipico_rua
from prata_pedido
where situacao_tempo = 'Válido'
group by cidade, segmento, faixa_horaria
-- com menos de 200 pedidos, os 10% mais lentos são menos de 20 casos e a régua balança com o acaso
having count(*) >= 200;

create or replace table ouro_pedido as
with comparado as (
    select p.*, r.limite_min, r.tipico_ciclo,
           -- em meios-segundos inteiros: em ponto flutuante, etapa empatada trocava de vencedora conforme o motor
           cast(round((min_cozinha - r.tipico_cozinha) * 120) as int) as excesso_cozinha,
           cast(round((min_espera - r.tipico_espera) * 120) as int) as excesso_espera,
           cast(round((min_rua - r.tipico_rua) * 120) as int) as excesso_rua
    from prata_pedido p
    left join ouro_regua r
      on p.situacao_tempo = 'Válido' and p.cidade = r.cidade and p.segmento = r.segmento and p.faixa_horaria = r.faixa_horaria
)
select *,
       case when limite_min is not null then min_ciclo > limite_min end as atrasado,
       -- soma dos atrasos menos os 10% que a régua marca em qualquer grupo: compara hub grande com hub pequeno
       case when limite_min is not null then if(min_ciclo > limite_min, 1, 0) - 0.1 end as atraso_alem,
       -- a base tem distâncias de milhares de km (o maior valor passa de 6.000 km); acima de 50 km é tratada como sem registro
       case when distancia_m is null or distancia_m > 50000 then 'Sem registro' when distancia_m < 1000 then 'Até 1 km' when distancia_m < 2000 then '1 a 2 km'
            when distancia_m < 3000 then '2 a 3 km' when distancia_m < 5000 then '3 a 5 km' else 'Mais de 5 km' end as faixa_distancia,
       -- a etapa do atraso é a que mais passou do tempo típico do grupo
       case when min_ciclo > limite_min then
            case greatest(excesso_cozinha, excesso_espera, excesso_rua)
                 when excesso_cozinha then 'Cozinha' when excesso_espera then 'Espera' else 'Rua' end
       end as etapa_atraso
from comparado;

create or replace table ouro_loja as
select id_loja, any_value(loja) as loja, any_value(hub) as hub, any_value(cidade) as cidade, any_value(segmento) as segmento,
       count(*)                                                        as pedidos,
       count_if(situacao = 'Cancelado')                                as cancelados,
       count_if(atrasado is not null)                                  as avaliados,
       count_if(atrasado)                                              as atrasados,
       count_if(etapa_atraso = 'Cozinha')                              as atraso_cozinha,
       count_if(etapa_atraso = 'Espera')                               as atraso_espera,
       count_if(etapa_atraso = 'Rua')                                  as atraso_rua,
       -- atrasos além dos 10% que a régua espera de qualquer loja: é por aqui que se escolhe onde agir
       count_if(atrasado) - 0.1 * count_if(atrasado is not null)       as atrasos_alem_do_esperado
from ouro_pedido
group by id_loja;
