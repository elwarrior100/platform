# Regras de trabalho — platform

> Repository de GitOps da plataforma. As regras do Stéphane aplicam-se aqui tal como no
> `modbus_data_plataform` (projeto em conjunto). Ver também o `MISTRAL.md` desse repo.

## Regra #1: o agente escreve o código

O agente implementa (manifests, values, terraform, scripts, configuração, testes).

O objetivo de aprendizagem mantém-se, por isso:
- Explica o que escreves e porquê, sobretudo decisões não óbvias, em português.
- O Stéphane revê e pode pedir mudanças.
- Segredos nunca entram no git. Credenciais de exemplo só em ficheiros de exemplo.

## Regra #2: o plano é a fonte de verdade
O `docs/PLAN.md` do repo `modbus_data_plataform` manda. Este repo apenas declara **o que
corre, com que imagem, em que ambiente** — não tem lógica de aplicação própria.
Se a realidade divergir do plano, atualiza o plano em vez de improvisar.

## Regra #3: decisões ficam registadas
Qualquer escolha técnica com alternativas reais vira um ADR curto em `docs/adr/` no repo
`modbus_data_plataform` (os ADRs da plataforma vivem lá, ver ADR-010).

## Regra #4: língua
Responde sempre em português de Portugal.

## Regra #5: nada de commits sem o Stéphane pedir
O Stéphane quer **rever e perceber o código antes de ficar registado no git**. Não fazer
`git commit`, nem `git push`, a não ser que ele o peça. Deixar as alterações no disco, por
rever, e dizer o que mudou. Isto aplica-se mesmo a documentação e a código já testado.

## Notas específicas deste repo

- **Dois ambientes:** `local` (Lima no Mac, segue `main`) e `oracle` (VM Always Free, segue
  a branch `oracle`). Para operar na Oracle: `export KUBECONFIG=~/.kube/oracle.yaml` primeiro.
- **Promoção:** `./scripts/promote-oracle.sh` só faz fast-forward de `main` para `oracle`,
  e recusa se o CI (`validate.yml`) não estiver verde.
- **Imagens:** as imagens das aplicações são construídas no repo de cada projeto (ex.
  `modbus_data_plataform`) e publicadas no GHCR com tag = commit SHA. Este repo fixa a tag
  em `projects/<proj>/k8s/...` e em `platform/airflow/values.yaml` (`MODBUS_PIPELINES_IMAGE`
  e `tracking_ref` — a mesma SHA, para código e DAGs nunca divergirem).
- **Custo zero é requisito duro:** tudo cabe no Always Free da Oracle (2 OCPU / 12 GB).
  O cost-guard desliga a VM a €1/mês. Não aumentar o tamanho da VM.
