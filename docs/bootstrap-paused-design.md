# Bootstrap pausado de cluster vazio — desenho, limitações e pendências (v4)

Estado: **proposta local, não integrada, não revista**. A existência deste script e dos seus testes
**NÃO desbloqueia o rebuild de VM vazia**: esse rebuild continua **BLOCKED** (decisão de 2026-12-27, ver
`README.md` e `docs/runbook.md`, «The VM is lost entirely») até (a) revisão independente deste desenho e
código e (b) um **drill real autorizado** num cluster de teste. Este documento descreve o que foi construído,
porquê, o que está provado offline e exactamente o que falta.

> **v4 (2026-12-28)**: ronda seguinte — a sessão principal **resolveu na fonte** o gap mlflow em
> `scripts/restore-databases.sh` (detecção PRÉ-mutação: Application `mlflow` em argocd OU Deployment
> `mlflow` na namespace mlflow ⇒ `MLFLOW_ENABLED=true`; ambos ausentes ⇒ skip explícito; erro de
> API/resposta inesperada ⇒ recusa). Este bootstrap **espelha exactamente essa condicionalidade** em vez de
> tratar `wait_secret mlflow mlflow` como incondicional (secção 5.2/5.3): **fresh oracle já não recusa**;
> local exige `mlflow/mlflow` (a Application pausada que o próprio passo 2 regista conta — o próprio
> restore documenta que «a paused bootstrap» activa mlflow); num retry com Application ou Deployment
> mlflow presentes o secret torna-se obrigatório (e recusa pré-mutação se não houver manifest no ambiente).
> Decisão registada (sessão principal): **NÃO** criar `envs/oracle/secret-store/mlflow.yaml` nem alargar o
> ClusterSecretStore sem o ADR-027 step 9. Suite v4: **53 cenários**, estáveis em 3 execuções (secção 11).
>
> **v3 (2026-12-28)**: segunda ronda de revisão (MEDIUM-1/2/3, LOW-5/6/7 + testes extra) — guard com
> **dois modos** (vacuidade fresh fora de kube-system vs. inventário no retry), ownership de ReplicaSet
> órfão/sem Deployment, **cobertura de secrets do restore derivada dos scripts** (com verificação final de
> cobertura), cross-check de **todos** os secretRefs, extração awk **portátil** (sem intervalos).

## 1. Problema

A sequência antiga de rebuild em cluster vazio era:

```
install-argocd.sh → kubectl apply -f envs/<env>/root-app.yaml → wait-secrets.sh → restore-mode.sh on
```

`envs/<env>/root-app.yaml` tem `syncPolicy.automated: {prune: true, selfHeal: true}`. No momento em que é
aplicado, o Argo CD começa a sincronizar a raíz e a criar as Applications filhas — **também com auto-sync** —
antes de `restore-mode.sh on` ter pausado alguma coisa. Writers (ingest/writer, Airflow scheduler/api-server,
lakeFS, …), Jobs e CronJobs podem arrancar e escrever num lago/base de dados vazios antes da pausa —
por isso o BLOCKED.

## 2. Princípios de desenho

1. **Nada é aplicado com auto-sync.** Root, AppProjects, Applications e ApplicationSets são registados com
   `automated` **removido** (`null` em strategic-merge apaga a chave; no-op em objectos que nunca a tiveram).
   Sem `automated`, o Argo CD regista os objectos mas **não sincroniza nada**.
2. **Tudo é derivado do repositório, nada é improvisado** (secção 4), com **validações** que recusam em
   caso de drift (renders sem `automated:`, forma do `valuesObject`, cruzamento secret zero ↔ todos os
   secretRefs, `InstancePrincipal` no oracle, mapeamentos de ExternalSecret sem duplicados).
3. **Guard pré-mutação estruturado, fail-closed, com dois modos** (v3): antes de `install-argocd.sh` ou de
   qualquer apply/helm, listings JSON + avaliador rígido (ownership por `ownerReferences`, nunca só labels):
   - **FRESH** (namespace argocd verifiavelmente ausente): **vacuidade fora de kube-system** — qualquer
     Deployment/StatefulSet/DaemonSet/ReplicaSet/Job/CronJob fora de kube-system, ou qualquer pod fora de
     kube-system (qualquer fase/proprietário), recusa. kube-system é a **única** allowlist; qualquer outra
     namespace de sistema (k3s etc.) precisaria de allowlist explícita — **pendência de drill, default
     conservador é recusar** (não inventada).
   - **INVENTORY** (retry / pós-apply): «quiescent w.r.t. the derived inventory» — auto-sync presente
     (incluindo `automated: {}`), workloads writer acima de 0, CRONWRITERS não suspensos, Jobs não inertes,
     e as regras rígidas de ownership de pods (secção 6). **Qualquer erro de API recusa.** Zero mutações
     antes de o guard passar.
4. **Fail-closed em todo o lado**: dry-run por defeito; `--apply` explícito; `--environment` e `--context`
   explícitos e verificados; `KUBECONFIG` obrigatório (nunca adivinhado); ambiente **nunca inferido**.
5. **Nenhuma alegação de estado não verificado**: backstop e mensagens de erro **neutros**; o banner
   «STATE: PAUSED» só depois de todas as verificações passarem (incluindo a cobertura de secrets e a
   re-verificação da condição mlflow — v4).
6. **Espera limitada (bounded) e segredos nunca expostos**: só existência de Secrets; nenhum valor lido,
   impresso ou em argv/log.
7. **O script nunca faz `off` nem restore destrutivo.**

## 3. Sequência segura (modo `--apply`)

```
0. preflight (só leituras): argumentos, ficheiros, derivações + validações (secção 4/5), renders locais,
   current-context == --context, cluster alcançável
   → GUARD PRÉ-MUTAÇÃO (dois modos, secção 2.3): qualquer finding ou erro de API ⇒ REFUSED, zero mutações
   → CONDIÇÃO MLFLOW (v4, secção 5.2): predição do render pausado + leituras no cluster que espelham
     restore-databases.sh (com guards de namespace); erro de API/resposta inesperada ⇒ REFUSED
   → mapeamento dos ExternalSecrets das secrets exigidas (incl. mlflow/mlflow SE a condição a exigir):
     secret exigida sem manifest no ambiente ⇒ REFUSED pré-mutação
1. scripts/install-argocd.sh + espera limitada pela API do Argo CD
2. kubectl apply do render PAUSADO (AppProjects + Applications + ApplicationSet + root, sem `automated`)
   + verificação de registo (root existe, ≥ 2 Applications, avaliador inventory limpo)
3. kubectl apply platform/k8s/00-namespaces.yaml          (namespaces só; zero pods — verificado, secção 5.1)
4. helm upgrade --install external-secrets …              (versão/repo/values/imagem derivados, secção 4)
5. local: espera limitada pelo secret zero (derivado + cross-check de todos os secretRefs) · oracle:
   InstancePrincipal validado · + kubectl apply <ClusterSecretStore>
   + kubectl apply <ExternalSecrets mapeados do restore — SÓ os docs necessários (secção 5.2)>
6. espera limitada por TODAS as secrets exigidas pelo restore (existência apenas; N dinâmico — 12 local,
   11 oracle fresh, 12 se mlflow for exigida)
7. kubectl apply platform/k8s/postgres/{priorityclass,postgres}.yaml + espera limitada por postgres-0 Ready
8. verificação final: avaliador (inventory) + root + RE-VERIFICAÇÃO da condição mlflow (v4) + COBERTURA
   (cada secret exigida existe) → só então o banner «STATE: PAUSED — … all N restore-required secrets
   present (coverage verified; mlflow condition: …)»
```

## 4. Derivações (fonte única de verdade)

| Parâmetro | Origem | Validação |
|---|---|---|
| Chart/values do Argo CD + AppProject bootstrap | `scripts/install-argocd.sh` (subprocesso) | — |
| Applications/ApplicationSets/AppProjects pausados | `envs/<env>/apps` via `platform/k8s/bootstrap-paused/<env>/kustomization.yaml` | render sem qualquer linha `automated:` |
| Root pausado | `envs/<env>/root-app.yaml` via kustomization temporária | nome `root`; sem `automated:` |
| Versão/repo/values/imagem do chart ESO | `platform/argocd/apps/external-secrets.yaml` | `installCRDs: true` + tag `@sha256:`; extracção **awk portátil** (match()/substr(), sem regex de intervalos — LOW-6; funciona em awk macOS antigo e GNU) |
| WRITERS/CRONWRITERS | `scripts/restore-mode.sh` (sed) | não-vazio |
| Secrets de dados | `platform/k8s/secrets/data.yaml` | não-vazio |
| **Inventário de secrets do restore** (v4) | `wait_secret` incondicionais de `scripts/restore-databases.sh` + `scripts/bootstrap-postgres-{ingest,serving,despesas}.sh` (+ secrets de dados), **com `mlflow/mlflow` excluído do inventário estático** e avaliado **condicionalmente por cluster** (secção 5.2) | ver secção 5.2 |
| **Secret zero (local)** | `scripts/eso-local-key.sh` | cruzado com **todos** os `secretRef` do ClusterSecretStore (privatekey + fingerprint + futuros — LOW-5); divergência ⇒ «secret zero drift» |
| **Oracle sem secret zero** | `envs/oracle/secret-store/cluster-secret-store.yaml` | tem de declarar `principalType: InstancePrincipal` |
| ClusterSecretStore | `envs/<env>/secret-store/cluster-secret-store.yaml` | ver acima |
| Postgres / Namespaces | `platform/k8s/postgres/*`, `platform/k8s/00-namespaces.yaml` | secção 5.1 |

## 5. Provisionamento, manifests aplicados e cobertura de secrets do restore

### 5.1 Manifests aplicados directamente — verificação por leitura (com asserções estáticas S0)

- `platform/k8s/00-namespaces.yaml`: **13 documentos, todos `kind: Namespace`**. Zero Jobs/initContainers/hooks.
- `platform/k8s/postgres/postgres.yaml` + `priorityclass.yaml`: ConfigMap + Service + StatefulSet +
  2 PriorityClass. **Zero Jobs, zero `initContainers:`, zero hooks, zero `lifecycle:`.**
  - **Finding (para a revisão independente decidir; a sessão principal trata o LOW-4 separadamente)**: o
    ConfigMap `postgres-init` (`10-lakefs.sh` em `/docker-entrypoint-initdb.d`) corre apenas no primeiro
    initdb de um PGDATA vazio e cria o role/database `lakefs` **dentro do Postgres** — provisionamento
    standard do repo (o mesmo manifest da app `data` em produção), necessário para `restore-databases.sh`.
    Não é Job/initContainer/hook; nenhum writer applicativo arranca.

### 5.2 Cobertura de secrets do restore (MEDIUM-3, v3; condicionalidade mlflow, v4)

- **Inventário estático exigido** (derivado, não hardcoded): os `wait_secret` **incondicionais** de
  `scripts/restore-databases.sh` + `scripts/bootstrap-postgres-ingest.sh` (ingest/ingest-db,
  monitoring/grafana-live) + `bootstrap-postgres-serving.sh` (airflow/serving-db, monitoring/grafana-serving)
  + `bootstrap-postgres-despesas.sh` (despesas/despesas) + as 4 secrets de dados
  (`platform/k8s/secrets/data.yaml`, necessárias ao próprio Postgres). **`mlflow/mlflow` é deliberadamente
  EXCLUÍDO deste inventário estático** (v4): desde a correcção da sessão principal em
  `scripts/restore-databases.sh` ele é **condicional por cluster**, não uma espera incondicional.
  **Total estático: 11 secrets.**
  - Excluídos com justificação: os secrets **opcionais if-guarded** (ops/ops-monitor, superset/superset,
    dashboard/ui-reader — os scripts verificam existência primeiro, não usam `wait_secret`) e os waits
    extra de `install-airflow.sh` (fernet/api-secret/jwt/admin/lakefs-credentials — o restore **não** corre
    install-airflow.sh; reproduz apenas a chamada `ensure_pg_role`).
- **Condição mlflow (v4) — espelha EXACTAMENTE `restore-databases.sh`, não é parsing de texto.** A secret
  `mlflow/mlflow` torna-se exigida **se e só se** a condição do cluster o disser, avaliada por duas vias
  complementares **antes de qualquer mutação**:
  1. **Predição do render pausado**: se o render pausado (que o passo 2 aplica) contém
     `kind: Application` com `name: mlflow`, a Application existirá após o passo 2 — e o próprio
     `restore-databases.sh` documenta que uma Application de bootstrap **pausada conta** como activar
     mlflow. A predição é exacta porque o banner só imprime se o passo 2 terminar com sucesso.
     Consequência: **local** (que tem `envs/local/apps/mlflow.yaml`) exige sempre `mlflow/mlflow`;
     **oracle fresh** (sem app mlflow em `envs/oracle/apps`) não a exige.
  2. **Leituras no cluster** (`mlflow_cluster_reasons`): espelham os comandos de detecção do restore
     exactamente — `kubectl -n argocd get application mlflow --ignore-not-found -o jsonpath='{.metadata.name}'`
     e `kubectl -n mlflow get deployment mlflow --ignore-not-found -o jsonpath='{.metadata.name}'` — com a
     mesma validação de resposta (vazio ou `mlflow`; **qualquer outra resposta recusa**) e **presença** como
     critério (um Deployment a 0 réplicas conta, como no restore). As leituras são **guardadas por
     existência de namespace** (namespace verifiavelmente ausente ⇒ «ausente» limpo, porque pré-bootstrap
     as namespaces podem ainda não existir; namespace presente + erro de API ⇒ **recusa**). Cobrem o retry
     e presença manual: se num retry a Application ou o Deployment mlflow existir, o secret torna-se
     obrigatório.
  - A condição é impressa (`mlflow condition: MLFLOW_REQUIRED=yes|no (<razões>)`) e **re-verificada na
    verificação final** (passo 8): se mlflow se tornou exigida durante o bootstrap sem cobertura, o banner
    **não aparece**.
- **Mapeamento**: cada secret exigida é mapeada ao seu manifest ExternalSecret entre os candidatos
  `platform/k8s/secrets/*.yaml`, `envs/<env>/secret-store/*.yaml`, `projects/*/k8s/*/secrets.yaml`.
  **Só docs `kind: ExternalSecret` são extraídos** (um `kind: Secret`/Deployment/Job/CronJob/DaemonSet
  literal num candidato recusa; duplicados recusam; `spec.target.name` em estilo bloco ou flow é lido,
  com fallback para `metadata.name`). **Só os docs mapeados são aplicados** (ESO materializa secrets;
  nenhum writer arranca; nenhum Deployment/Job/CronJob é aplicado — provado nos testes).
- **Recusa pré-mutação** se uma secret exigida não tiver manifest no ambiente (secção 5.3).
- **Espera bounded** por TODAS as secrets exigidas (passo 6; N dinâmico: 12 local, 11 oracle fresh) +
  **verificação final de cobertura** (passo 8): cada secret exigida tem de existir (leitura de existência,
  nunca valores) ou **o banner não aparece**.

### 5.3 `mlflow/mlflow` no oracle — RESOLVIDO na fonte pela sessão principal (v4)

Na v3 este bootstrap surfava um **gap latente do repo**: `restore-databases.sh` fazia
`wait_secret mlflow mlflow` incondicionalmente mas só exista manifest ExternalSecret em
`envs/local/secret-store/mlflow.yaml` (mlflow é «local only until ADR-027 step 9»), pelo que o bootstrap
oracle recusava pré-mutação.

**A sessão principal resolveu o gap na fonte** (`scripts/restore-databases.sh`, testes
`restore-databases-test.sh` e `restore-databases-pg-test.sh` a passar na main): o restore faz agora
detecção e preflight **antes de qualquer mutação** — Application `mlflow` em argocd OU Deployment `mlflow`
na namespace mlflow ⇒ `MLFLOW_ENABLED=true` e `wait_secret mlflow mlflow` obrigatório imediatamente, antes
de staging, roles ou DROP; **ambos ausentes ⇒ skip explícito** (oracle actual, app local-only até ADR-027
step 9), **sem criar secret/grant novo**; erro de API ou resposta inesperada ⇒ recusa antes de qualquer
DROP. No passo 3 ficam apenas `ensure_pg_role` e REVOKE. O LOW-1 da revisão final (espera tardia) ficou
fechado com asserção de ordem e um cenário de secret em falta sem qualquer mutação. Este bootstrap v4
**espelha exactamente essa condicionalidade** (secção 5.2) em vez de a tratar como texto incondicional.

**Decisão registada (sessão principal, fora do meu scope de escrita)**: **NÃO** criar
`envs/oracle/secret-store/mlflow.yaml` nem alargar as condições do ClusterSecretStore sem o ADR-027
step 9. Consequências provable nos testes v4: oracle fresh passa com 11 secrets (S4/S6a); local exige
`mlflow/mlflow` (S3/S5/S12); retry oracle com Application mlflow pausada ou Deployment mlflow presente
(mesmo a 0 réplicas) torna o secret obrigatório e **recusa pré-mutação** por não haver manifest no
ambiente (S4b/S6b/S6c); erro de leitura da Application/Deployment recusa (S25a/S25b).

## 6. O avaliador estruturado (v3) — modos e regras rígidas

Um único avaliador Python (embutido, stdlib apenas) é usado pelo guard, pela verificação de registo e pela
verificação final. Entradas: listings JSON (pods, jobs, replicasets, deployments, statefulsets, daemonsets,
cronjobs, applications, applicationsets) + WRITERS/CRONWRITERS + modo.

**Modo FRESH** (argocd ausente): vacuidade fora de `kube-system` — qualquer Deployment/StatefulSet/
DaemonSet/ReplicaSet/Job/CronJob fora de kube-system recusa; qualquer pod fora de kube-system recusa
(qualquer fase/proprietário). kube-system é allowlist total (pods/jobs de sistema não falsas-positivam —
testado em G13).

**Modo INVENTORY** (retry/pós-apply) — regras:
1. Application/ApplicationSet com `automated` **presente e não-nulo** ⇒ finding (**`automated: {}` conta
   como activo** — testado em G8).
2. Deployment/StatefulSet ∈ WRITERS com réplicas (spec — ausente conta como 1 — ou status) > 0 ⇒ finding.
3. CronJob ∈ CRONWRITERS com `suspend` ≠ true ⇒ finding.
4. Job com `active` > 0/inválido, ou sem condição Complete/Failed verdadeira e sem `suspend=true` ⇒ finding
   (`active=0` sozinho não prova nada — mesma regra do `restore-mode.sh check`).
5. Pods — schema rígido por `ownerReferences`:
   - >1 ownerReference ⇒ finding (conflito);
   - owner `Job`: label conflituosa ⇒ finding; Job ausente da listagem + pod não-terminal ⇒ finding
     (órfão); pod **não-terminal ou sem fase** ⇒ finding (**inclui Job Complete com pod ainda Running —
     H15/H17, testado em G9/V6**);
   - label `job-name` sem ownerReference Job ⇒ finding (ownership desconhecida, qualquer fase);
   - owner `ReplicaSet` **ausente da listagem** ⇒ finding se pod não-terminal (MEDIUM-2, G14/V7);
   - owner `ReplicaSet` **sem ownerReference Deployment** ⇒ finding se pod não-terminal (MEDIUM-2, G15);
   - cadeia RS→Deployment (ou StatefulSet/DaemonSet directo) que chega a WRITERS + pod não-terminal ⇒ finding;
   - **owner kind desconhecido** (fora de Job/ReplicaSet/StatefulSet/Deployment/DaemonSet) fora de
     kube-system ⇒ finding (conservador; cobre owners custom tipo Rollout);
   - pod no namespace `airflow` (ou label `kubernetes_executor=True`) não-terminal ⇒ finding;
   - pod «bare» não-terminal fora de kube-system ⇒ finding;
   - **pods normais (Argo CD/ESO/Postgres/sistema) NÃO são confundidos com Job pods** (S5, G13).
6. Qualquer erro de API numa listagem ⇒ recusa.

**Caveat documentado**: em modo INVENTORY, Jobs do kube-system ainda activos (ex.: `helm-install-*` de um
k3s a arrancar) recusam — conservador, consistente com `restore-mode.sh check`. Em modo FRESH kube-system é
allowlist total. Se um drill legítimo for bloqueado por isto, a decisão de afinar é da revisão.

## 7. Cobertura dos testes offline (v4 — 53 cenários)

`scripts/tests/bootstrap-empty-cluster-paused-test.sh` — fake kubectl stateful v4 (estado JSON + injecção
`FAKE_ERRORS` com contadores `:N`/`:once` e **por-secret `:N`** + injecção de pods/jobs `FAKE_INJECT_*` +
delays; **leituras singulares** `get application <name>` e `get deployment <name>` com suporte a
`--ignore-not-found`, espelhando os comandos de detecção do restore) e fake helm v3 (workloads realistas
Deployment→ReplicaSet→pod com ownerReferences); listings `-o json` realistas (incl. daemonsets);
`kustomize` delegado no kubectl **real**. Asserções de **estado final E ordem** (números de linha), não só
grep.

- **S0** estático: manifests limpos; initdb documentado; backstop neutro.
- **S1–S3** CLI, contexto errado, dry-run local (plano com guard, secret zero derivado, cobertura de
  secrets, **`MLFLOW_REQUIRED=yes` via predição do render**; zero mutações).
- **S4/S4b** dry-run oracle (v4): fresh **passa sem mlflow** (`MLFLOW_REQUIRED=no`, 11 docs, zero
  mutações); com Application mlflow pausada pré-existente **recusa** (mlflow exigida, sem manifest).
- **S5** happy local: 17 apps pausadas; **as 12 secrets do restore mapeadas, aplicadas (12 APPLY
  ExternalSecret), esperadas e presentes** (cobertura derivada no próprio teste a partir dos scripts);
  pods normais sem falso-positivo; ordem provada; zero `automated=yes`/Deployment/Job/CronJob/DaemonSet
  aplicados; banner com a frase precisa.
- **S6a/S6b/S6c** oracle apply (v4): fresh **happy path completo sem mlflow** (19 apps, 11 secrets
  cobertas, `MLFLOW_REQUIRED=no`, zero leituras/escritas de `mlflow/mlflow`); retry com **Application
  mlflow pausada** ⇒ exigida + recusa pré-mutação; retry com **Deployment mlflow a 0 réplicas** ⇒
  exigida (presença, como no restore) + recusa pré-mutação — ambos com zero mutações.
- **S7/S8a/S8b** erros de API (apply, guard, verificação final) → aborto neutro.
- **S9/S10/S10b** secrets em falta (zero, primeiro da lista, meio da lista) → espera bounded exacta
  (3 tentativas), erro claro, Postgres nunca aplicado.
- **S11** secrets tardios OK · **S12** retry idempotente (guard inventory passa no próprio estado;
  `MLFLOW_REQUIRED=yes` por leitura no cluster + `GET secret mlflow/mlflow present`).
- **S13/S14** cluster com auto-sync / writer activo → REFUSED sem falsa alegação de pausa.
- **S15/S16** timeout Postgres, falha helm ESO.
- **G1–G9** (inventário): Job activo, Job não inerte, CRONWRITER não suspenso, pod Airflow, cadeia writer,
  órfão de Job, erro de API, **`automated:{}`**, **Job Complete com pod Running** — cada um com zero
  APPLY/HELM/SCALE/PATCH.
- **G10–G12** (fresh, MEDIUM-1): Deployment etl/nightly + pod, CronJob fora da lista, owner custom
  Rollout — vacuidade fora de kube-system, zero mutações.
- **G13**: workloads/jobs **só em kube-system** → guard fresh **passa** e o bootstrap completa
  (allowlist sem falsos positivos).
- **G14/G15** (MEDIUM-2, inventário): pod owned por RS **ausente** (nome ingest/writer-abc) / RS **sem
  ownerReference Deployment** → recusa, zero mutações.
- **V1–V7** (verificação final, injecção após o guard): label removida, ownerRef removido com label,
  múltiplos owners, fase ausente, órfão, **Complete+Running**, **RS ausente**.
- **S22**: verificação final de **cobertura** recusa quando uma secret exigida falha depois da espera
  (injecção `:2` por secret) — sem banner.
- **S17** auto-check · **S18/S23** drift do secret zero (rename global; **rename só do fingerprint** —
  LOW-5) · **S19** oracle sem InstancePrincipal · **S20** asserção do nome derivado · **S24** (LOW-6) a
  tag de imagem derivada por awk portátil **igual à do manifest**.
- **S25a/S25b** (v4): erro de API na leitura da **Application mlflow** / do **Deployment mlflow** ⇒
  «the mlflow condition could not be evaluated» + recusa, **zero mutações**, sem alegação de pausa.

## 8. Limitações — o rebuild continua BLOCKED

1. **Isto não é uma autorização nem um drill.** Rebuild continua BLOCKED até revisão independente + drill
   real autorizado (kind/Lima descartável, **nunca** a VM Oracle de produção), com `restore-mode.sh on` +
   `check` + restore + `off` completos.
2. **Não testado contra cluster real** (fakes offline); comportamento real do Argo CD/ApplicationSet e a
   adopção dos recursos provisionados directamente no `off` — é o que o drill deve verificar.
3. **Condicionalidade mlflow espelhada, não garantida por construção** (v4): o bootstrap lê a mesma
   condição que o restore (comandos idênticos + predição do render), mas se `restore-databases.sh` mudar a
  _detecção_ no futuro, este script tem de ser actualizado em conjunto — as derivation assertions e os
   testes S4–S6/S25 detectam drift, a manutenção futura tem de a acompanhar.
4. **SeaweedFS/lakeFS não provisionados**; o restore do lago precisa de decisão própria (o tooling de
   restore do lago — ex. credenciais lakeFS do writer — está fora do inventário de `restore-databases.sh`;
   pendência de análise de cobertura própria).
5. **Namespaces backup/ops (oracle)** só existem quando as apps sincronizarem; drill deve confirmar
   `restore-mode.sh` com namespaces ausentes.
6. **Adopção pelo Argo CD** dos recursos aplicados directamente no primeiro sync após `off` — observar no
   drill, app a app.
7. **Finding do initdb do Postgres** (5.1) — decisão da revisão (LOW-4 é tratado separadamente pela
   sessão principal em `platform/k8s/postgres/postgres.yaml`, que **não** foi editado aqui).
8. **Allowlist de namespaces de sistema**: só kube-system é allowlistado no guard fresh; qualquer outra
   namespace de sistema k3s precisaria de decisão explícita — **pendência de drill, default recusar**
   (MEDIUM-1; não inventada).
9. **LOW-7 (documentado, não alargado)**: Applications fora do namespace `argocd` **não são usadas neste
   repo** (todas as Applications/ApplicationSets vivem em argocd; o root e os projects também). O
   avaliador lista apenas `-n argocd`; alargar a outros namespaces fica registado como não necessário.
10. Derivações por awk/sed/grep dependem da forma actual dos ficheiros; as validações + testes S18–S25
    detectam drift, mas a manutenção futura tem de as manter.
11. O script **não corre `restore-mode.sh on`** (de propósito: `on` cria os ficheiros de estado de que
    `off` depende).

## 9. O que falta para integração (sessão principal)

1. ~~Decidir o gap mlflow/oracle~~ — **resolvido na fonte pela sessão principal** (v4, secção 5.3);
   decisão registada de NÃO criar `envs/oracle/secret-store/mlflow.yaml` sem ADR-027 step 9.
2. **`Makefile`** — adicionar o teste ao alvo `test-scripts`.
3. **`.github/workflows/validate.yml`** — adicionar o teste; adicionar `platform/k8s/bootstrap-paused` ao
   kubeconform (verificado: passa) e opcionalmente um render+validação dos dois ambientes pausados.
4. **`docs/runbook.md`** (a sessão principal trata; eu não editei) — reescrever o passo 4 do rebuild com o
   bootstrap pausado + `restore-mode.sh on`/`check` + restore + `off`, drill como pré-condição.
5. **`README.md`** — actualizar o BLOCKED e a tabela de scripts, só depois do drill.
6. **Drill real autorizado** — cluster descartável, `KUBECONFIG` explícito, `--environment` + `--context`,
   `--apply`, `restore-mode.sh check`, restore de dumps de teste, `off`, observação da adopção.
7. **Revisão independente** do script v4, manifests e testes (incl. finding 5.1 e caveats das secções 6/8).
8. Decisões sobre SeaweedFS/lakeFS no restore do lago, namespaces backup/ops, allowlist de namespaces de
   sistema.

## 10. Ficheiros novos (todos; nenhum ficheiro existente foi alterado)

```
platform/k8s/bootstrap-paused/local/kustomization.yaml     render pausado de envs/local/apps
platform/k8s/bootstrap-paused/oracle/kustomization.yaml    render pausado de envs/oracle/apps
scripts/bootstrap-empty-cluster-paused.sh                  o script v4
scripts/tests/bootstrap-empty-cluster-paused-test.sh       testes offline v4 (53 cenários)
docs/bootstrap-paused-design.md                            este documento
```

`platform/k8s/postgres/postgres.yaml`, `scripts/restore-databases.sh` e `docs/runbook.md` **não foram
editados** (LOW-4/correção mlflow/runbook são da sessão principal). `git status`: apenas os 5 caminhos
novos em `??`.

## 11. Mapeamento das correcções ao follow-up da revisão + resultados exactos

**v4 (ronda actual — condicionalidade mlflow):**

| Item | Correção | Testes |
|---|---|---|
| v4 mlflow | Inventário estático exclui `mlflow/mlflow`; condição por cluster espelhando `restore-databases.sh` exactamente (predição do render pausado + leituras com guard de namespace, mesmos comandos/jsonpath, resposta '' ou 'mlflow', presença conta mesmo a 0 réplicas); re-verificação na verificação final; recusa pré-mutação se exigida sem manifest | S3/S5/S12 (local exige), S4/S6a (oracle fresh passa sem mlflow), S4b/S6b (Application pausada ⇒ exigida + recusa), S6c (Deployment a 0 réplicas ⇒ exigida + recusa), S25a/S25b (erro de leitura ⇒ recusa, zero mutações) |
| v4 doc | Secção 5.3 reescrita: gap resolvido na fonte; decisão de NÃO criar manifest oracle mlflow sem ADR-027 step 9 | — |

**v3 (ronda anterior — MEDIUM/LOW):**

| Item | Correção | Testes |
|---|---|---|
| MEDIUM-1 | Guard com modos FRESH (vacuidade fora de kube-system: qualquer workload/Job/CronJob/pod) vs INVENTORY (retry); wording «quiescent w.r.t. derived inventory»; allowlist só kube-system, resto documentado como pendência | G10–G12 (fresh: etl/nightly, cronjob fora da lista, owner Rollout), G13 (kube-system passa), S12 (retry inventário passa) |
| MEDIUM-2 | RS órfão (ausente da listagem) ou sem ownerRef Deployment ⇒ ownership desconhecida ⇒ recusa se pod não-terminal | G14 (RS ausente, nome ingest/writer-abc), G15 (RS sem Deployment), V7 (verify) |
| MEDIUM-3 | Inventário de secrets do restore derivado dos scripts; mapeamento para ExternalSecrets (só docs ExternalSecret, kinds validados, sem duplicados); aplicação só dos docs necessários; espera bounded de todos; verificação final de cobertura (sem banner se falhar) | S5 (cobertura completa derivada no teste), S6a/S6b/S6c, S10/S10b, S22, S4/S4b |
| LOW-5 | Cross-check de **todos** os secretRefs (privatekey+fingerprint+futuros) | S23 (rename só do fingerprint), S18 |
| LOW-6 | Extracção valuesObject reescrita com match()/substr() (sem intervalos; awk macOS antigo + GNU) + tag de imagem derivada | S24 (tag derivada = tag do manifest), S3 |
| Extra | `automated:{}` recusado; Job Complete com pod Running recusado | G8, G9, V6 |
| LOW-7 | Documentado (secção 8.9): Applications fora de argocd não usadas neste repo; não alargado | — |

**Comandos executados e resultados exactos (v4, 2026-12-28, esta máquina):**

```
bash -n scripts/bootstrap-empty-cluster-paused.sh                                    → OK (rc=0)
bash -n scripts/tests/bootstrap-empty-cluster-paused-test.sh                          → OK (rc=0)
shellcheck -x -S error (ambos)                                                        → OK (rc=0, sem saída)
./scripts/tests/bootstrap-empty-cluster-paused-test.sh                                → ALL PAUSED-BOOTSTRAP
                                                                                        TESTS PASSED (v4)
                                                                                        — 53 cenários (53
                                                                                        linhas «ok »),
                                                                                        estável em 3
                                                                                        execuções
                                                                                        (saídas idênticas)
kubectl kustomize platform/k8s/bootstrap-paused/local    → 23 docs, 0 automated:
kubectl kustomize platform/k8s/bootstrap-paused/oracle   → 25 docs, 0 automated:
kubeconform -strict -summary -ignore-missing-schemas -schema-location default \
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
  <renders local+oracle> platform/k8s/bootstrap-paused/{local,oracle}/kustomization.yaml \
                                                                                     → Summary: 50 resources
                                                                                        in 4 files —
                                                                                        Valid: 50, Invalid: 0,
                                                                                        Errors: 0 (rc=0)
```

Não foi executado `make validate` global (edições concorrentes). Não foi tocado em nenhum cluster
(Lima/Oracle/outro), OCI, ou `~/.kube/oracle.yaml`. Nenhum commit/push/PR. Nenhum `--apply` real.

**Limites reais conhecidos**: (a) a condicionalidade mlflow é **espelhada** do restore, não garantida por
construção — mudanças futuras na deteção de `restore-databases.sh` exigem actualizar este script
(secção 8.3); (b) o guard fresh allowlista apenas kube-system — um k3s com pods de sistema noutras
namespaces recusaria (pendência de drill, secção 8.8); (c) tudo é offline com fakes — o comportamento
real do Argo CD/ESO só é provado no drill.
