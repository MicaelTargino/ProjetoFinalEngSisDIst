# ADR-008: Segurança da cadeia de entrega (DevSecOps)

- **Status:** aceito
- **Data:** 10/12/2026

## Contexto

Os quatro serviços viram imagens de container. Uma imagem carrega o binário, as bibliotecas Go e o que vier da imagem base. Sem controle, uma dependência vulnerável ou um segredo esquecido chega até a execução sem ninguém perceber. O documento da disciplina valoriza especialmente DevSecOps e supply chain security.

## Decisão

A segurança entra no pipeline (*shift-left*), em todo push e pull request (`.github/workflows/security.yml`):

| Etapa | Ferramenta | O que barra |
| --- | --- | --- |
| SCA do código | `govulncheck` | Vulnerabilidade conhecida numa função **efetivamente chamada** pelo código (Go e bibliotecas) |
| Repositório | Trivy (`fs`) | Dependências vulneráveis, segredos commitados e erros de configuração (Dockerfile, Compose) de severidade alta ou crítica |
| Imagens | Trivy (`image`), uma por serviço | Vulnerabilidade alta ou crítica com correção disponível dentro da imagem final |
| Inventário | SBOM CycloneDX por imagem | Nada: é o registro do que foi entregue, guardado como artefato do CI |

As imagens são **distroless e não-root**: sem shell, sem gerenciador de pacotes e sem usuário privilegiado. O healthcheck é o próprio binário (`/app healthcheck`). As actions de terceiros ficam fixadas por SHA.

Também nesta entrega: o Go foi de 1.24 para **1.26**. A 1.24 saiu do suporte em fevereiro de 2026 e não recebe mais correções de segurança da biblioteca padrão, então o `govulncheck` passaria a falhar assim que o código usasse `net/http` e `crypto`.

## Alternativas consideradas

| Alternativa | Por que foi descartada |
| --- | --- |
| Assinar as imagens com Cosign (Sigstore) | Precisa publicar as imagens num registry (GHCR) e dar ao CI permissão de escrita. As imagens deste projeto só existem localmente e no CI; fica como próximo passo. |
| Imagem base Alpine | Tem shell e `apk`: superfície de ataque maior e mais CVEs para triar. |
| Políticas como código (OPA/Conftest) para o Compose | O Trivy `misconfig` já cobre as regras que importam aqui (usuário root, segredos, portas). |

## Consequências

**Positivas**

- Nenhuma imagem com vulnerabilidade alta ou crítica corrigível chega ao `main` sem o CI ficar vermelho.
- O SBOM permite responder "estamos afetados pela CVE X?" sem reconstruir nada.

**Negativas**

- Uma CVE nova numa biblioteca pode deixar o CI vermelho sem nenhuma mudança no código (por isso o scan também roda toda segunda-feira).
- Os segredos de desenvolvimento continuam no `.env.example` e no `kong.yml`, documentados e excluídos do scan. Um cofre (Vault, SOPS) não foi adotado: ver trade-offs em docs/TRADE-OFFS.md.
