#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <time.h>
#include <pthread.h>

#define QTD_PROCESSOS 3
#define QTD_PRODUTORES 3
#define QTD_CONSUMIDORES 3
#define CAPACIDADE 5
#define PADRAO_RELOGIOS 10
#define PADRAO_UNIDADE_MS 1000

typedef struct {
    int valores[QTD_PROCESSOS];
} Relogio;

typedef struct {
    int origem;
    Relogio relogio;
} Mensagem;

/* estado compartilhado */
static Mensagem buffer[CAPACIDADE];
static int pos_leitura = 0;
static int pos_escrita = 0;
static int ocupados = 0;
static int produtores_restantes = QTD_PRODUTORES;

static pthread_mutex_t trava_buffer = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t tem_espaco = PTHREAD_COND_INITIALIZER;
static pthread_cond_t tem_dado = PTHREAD_COND_INITIALIZER;

/* configuração da execução */
static long intervalo_produtor;
static long intervalo_consumidor;
static int total_por_produtor;

/* saída */
static pthread_mutex_t trava_saida = PTHREAD_MUTEX_INITIALIZER;
static struct timespec t0;

static void dormir_ms(long ms) {
    struct timespec espera = { ms / 1000, (ms % 1000) * 1000000L };
    while (nanosleep(&espera, &espera) == -1)
        ;
}

static double segundos_desde_inicio(void) {
    struct timespec agora;
    clock_gettime(CLOCK_MONOTONIC, &agora);
    return (agora.tv_sec - t0.tv_sec) + (agora.tv_nsec - t0.tv_nsec) / 1e9;
}

static void registrar(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

static void registrar(const char *fmt, ...) {
    va_list ap;
    pthread_mutex_lock(&trava_saida);
    printf("[%6.2fs] ", segundos_desde_inicio());
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    fflush(stdout);
    pthread_mutex_unlock(&trava_saida);
}

static void abortar(const char *onde, int codigo) {
    fprintf(stderr, "Erro em %s (codigo %d)\n", onde, codigo);
    exit(EXIT_FAILURE);
}

static void inserir(const Mensagem *m, int quem) {
    pthread_mutex_lock(&trava_buffer);

    while (ocupados == CAPACIDADE) {
        registrar("Produtor %d: fila CHEIA (%d/%d), aguardando espaço",
                  quem, ocupados, CAPACIDADE);
        pthread_cond_wait(&tem_espaco, &trava_buffer);
    }

    buffer[pos_escrita] = *m;
    pos_escrita = (pos_escrita + 1) % CAPACIDADE;
    ocupados++;
    registrar("Produtor %d: colocou (%d,%d,%d) na fila [%d/%d]",
              quem, m->relogio.valores[0], m->relogio.valores[1],
              m->relogio.valores[2], ocupados, CAPACIDADE);

    pthread_cond_signal(&tem_dado);
    pthread_mutex_unlock(&trava_buffer);
}

/* devolve 0 quando não há mais nada para consumir */
static int remover(Mensagem *m, int quem) {
    pthread_mutex_lock(&trava_buffer);

    while (ocupados == 0) {
        if (produtores_restantes == 0) {
            pthread_mutex_unlock(&trava_buffer);
            return 0;
        }
        registrar("Consumidor %d: fila VAZIA, aguardando relógio", quem);
        pthread_cond_wait(&tem_dado, &trava_buffer);
    }

    *m = buffer[pos_leitura];
    pos_leitura = (pos_leitura + 1) % CAPACIDADE;
    ocupados--;
    registrar("Consumidor %d: retirou (%d,%d,%d) do produtor %d [%d/%d]",
              quem, m->relogio.valores[0], m->relogio.valores[1],
              m->relogio.valores[2], m->origem, ocupados, CAPACIDADE);

    pthread_cond_signal(&tem_espaco);
    pthread_mutex_unlock(&trava_buffer);
    return 1;
}

static void avisar_fim_produtor(void) {
    pthread_mutex_lock(&trava_buffer);
    produtores_restantes--;
    if (produtores_restantes == 0)
        pthread_cond_broadcast(&tem_dado);
    pthread_mutex_unlock(&trava_buffer);
}

static void *rotina_produtor(void *arg) {
    int meu_id = (int)(long) arg;
    Mensagem m;
    m.origem = meu_id;
    memset(&m.relogio, 0, sizeof(m.relogio));

    for (int n = 0; n < total_por_produtor; n++) {
        m.relogio.valores[meu_id]++;
        inserir(&m, meu_id);
        dormir_ms(intervalo_produtor);
    }

    avisar_fim_produtor();
    registrar("Produtor %d: terminou", meu_id);
    return NULL;
}

static void *rotina_consumidor(void *arg) {
    int meu_id = (int)(long) arg;
    Mensagem m;
    int total = 0;

    while (remover(&m, meu_id)) {
        total++;
        dormir_ms(intervalo_consumidor);
    }

    registrar("Consumidor %d: terminou (%d relógios consumidos)", meu_id, total);
    return NULL;
}

static void mostrar_uso(const char *nome) {
    fprintf(stderr, "Uso: %s <cheia|vazia> [unidade_ms] [relogios_por_produtor]\n", nome);
}

static int ler_positivo(const char *s, long *saida) {
    char *resto;
    long n = strtol(s, &resto, 10);
    if (*s == '\0' || *resto != '\0' || n <= 0)
        return 0;
    *saida = n;
    return 1;
}

int main(int argc, char *argv[]) {
    long unidade = PADRAO_UNIDADE_MS;
    long total = PADRAO_RELOGIOS;
    pthread_t produtores[QTD_PRODUTORES], consumidores[QTD_CONSUMIDORES];
    int rc;

    if (argc < 2 || argc > 4) {
        mostrar_uso(argv[0]);
        return EXIT_FAILURE;
    }
    if (argc >= 3 && !ler_positivo(argv[2], &unidade)) {
        fprintf(stderr, "unidade_ms inválida: %s\n", argv[2]);
        mostrar_uso(argv[0]);
        return EXIT_FAILURE;
    }
    if (argc == 4 && !ler_positivo(argv[3], &total)) {
        fprintf(stderr, "relogios_por_produtor inválido: %s\n", argv[3]);
        mostrar_uso(argv[0]);
        return EXIT_FAILURE;
    }

    if (strcmp(argv[1], "cheia") == 0) {
        intervalo_produtor = unidade;
        intervalo_consumidor = 2 * unidade;
    } else if (strcmp(argv[1], "vazia") == 0) {
        intervalo_produtor = 2 * unidade;
        intervalo_consumidor = unidade;
    } else {
        fprintf(stderr, "Cenário inválido: %s\n", argv[1]);
        mostrar_uso(argv[0]);
        return EXIT_FAILURE;
    }
    total_por_produtor = (int) total;

    clock_gettime(CLOCK_MONOTONIC, &t0);

    registrar("Cenário '%s': produtor a cada %ld ms, consumidor a cada %ld ms, "
              "fila com %d posições, %d relógios por produtor",
              argv[1], intervalo_produtor, intervalo_consumidor,
              CAPACIDADE, total_por_produtor);

    for (long i = 0; i < QTD_PRODUTORES; i++) {
        rc = pthread_create(&produtores[i], NULL, rotina_produtor, (void *) i);
        if (rc != 0)
            abortar("pthread_create (produtor)", rc);
    }
    for (long i = 0; i < QTD_CONSUMIDORES; i++) {
        rc = pthread_create(&consumidores[i], NULL, rotina_consumidor, (void *) i);
        if (rc != 0)
            abortar("pthread_create (consumidor)", rc);
    }

    for (int i = 0; i < QTD_PRODUTORES; i++)
        pthread_join(produtores[i], NULL);
    for (int i = 0; i < QTD_CONSUMIDORES; i++)
        pthread_join(consumidores[i], NULL);

    registrar("Fim da execução");
    return EXIT_SUCCESS;
}
