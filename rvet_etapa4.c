#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCESSOS 3
#define TAMANHO_FILA 5
#define MAX_RELOGIOS_CANAL 16
#define VALOR_MARCADOR -1
#define TAG_CLOCK 0

typedef struct Clock {
    int p[NUM_PROCESSOS];
} Clock;

typedef struct Mensagem {
    int processo;
    Clock clock;
} Mensagem;

typedef struct Fila {
    Mensagem itens[TAMANHO_FILA];
    int inicio;
    int fim;
    int quantidade;
    int fechada;
    pthread_mutex_t mutex;
    pthread_cond_t nao_cheia;
    pthread_cond_t nao_vazia;
} Fila;

typedef struct EstadoSnapshot {
    int iniciado;
    int estado_salvo;
    int concluido;
    int canais_pendentes;
    int marcador_recebido[NUM_PROCESSOS];
    Clock estado;
    Clock canal[NUM_PROCESSOS][MAX_RELOGIOS_CANAL];
    int qtd_canal[NUM_PROCESSOS];
} EstadoSnapshot;

static const int RECEBIMENTOS_ESPERADOS[NUM_PROCESSOS] = {4, 4, 3};

static int meu_rank;
static Fila fila_recepcao;
static Fila fila_envio;
static EstadoSnapshot snapshot;

static void Falha(const char *operacao, int codigo) {
    fprintf(stderr, "[P%d] Erro em %s (codigo %d)\n", meu_rank, operacao, codigo);
    MPI_Abort(MPI_COMM_WORLD, EXIT_FAILURE);
    exit(EXIT_FAILURE);
}

static void VerificaMPI(int codigo, const char *operacao) {
    if (codigo != MPI_SUCCESS)
        Falha(operacao, codigo);
}

static void VerificaPthread(int codigo, const char *operacao) {
    if (codigo != 0)
        Falha(operacao, codigo);
}

static void IniciaFila(Fila *fila) {
    fila->inicio = 0;
    fila->fim = 0;
    fila->quantidade = 0;
    fila->fechada = 0;
    VerificaPthread(pthread_mutex_init(&fila->mutex, NULL), "pthread_mutex_init");
    VerificaPthread(pthread_cond_init(&fila->nao_cheia, NULL), "pthread_cond_init");
    VerificaPthread(pthread_cond_init(&fila->nao_vazia, NULL), "pthread_cond_init");
}

static void DestroiFila(Fila *fila) {
    pthread_mutex_destroy(&fila->mutex);
    pthread_cond_destroy(&fila->nao_cheia);
    pthread_cond_destroy(&fila->nao_vazia);
}

static void EnfileiraTravado(Fila *fila, const Mensagem *msg) {
    while (fila->quantidade == TAMANHO_FILA)
        pthread_cond_wait(&fila->nao_cheia, &fila->mutex);

    fila->itens[fila->fim] = *msg;
    fila->fim = (fila->fim + 1) % TAMANHO_FILA;
    fila->quantidade++;

    pthread_cond_signal(&fila->nao_vazia);
}

static void Enfileira(Fila *fila, const Mensagem *msg) {
    pthread_mutex_lock(&fila->mutex);
    EnfileiraTravado(fila, msg);
    pthread_mutex_unlock(&fila->mutex);
}

static int Desenfileira(Fila *fila, Mensagem *msg) {
    pthread_mutex_lock(&fila->mutex);

    while (fila->quantidade == 0) {
        if (fila->fechada) {
            pthread_mutex_unlock(&fila->mutex);
            return 0;
        }
        pthread_cond_wait(&fila->nao_vazia, &fila->mutex);
    }

    *msg = fila->itens[fila->inicio];
    fila->inicio = (fila->inicio + 1) % TAMANHO_FILA;
    fila->quantidade--;

    pthread_cond_signal(&fila->nao_cheia);
    pthread_mutex_unlock(&fila->mutex);
    return 1;
}

static void FechaFila(Fila *fila) {
    pthread_mutex_lock(&fila->mutex);
    fila->fechada = 1;
    pthread_cond_broadcast(&fila->nao_vazia);
    pthread_mutex_unlock(&fila->mutex);
}

static Clock NovoMarcador(void) {
    Clock marcador;
    for (int i = 0; i < NUM_PROCESSOS; i++)
        marcador.p[i] = VALOR_MARCADOR;
    return marcador;
}

static int EhMarcador(const Clock *clock) {
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (clock->p[i] != VALOR_MARCADOR)
            return 0;
    }
    return 1;
}

static void GravaRelogioTravado(const Mensagem *msg) {
    int canal = msg->processo;

    if (!snapshot.iniciado || snapshot.marcador_recebido[canal])
        return;
    if (snapshot.qtd_canal[canal] == MAX_RELOGIOS_CANAL)
        Falha("registro do estado do canal (limite excedido)", canal);

    snapshot.canal[canal][snapshot.qtd_canal[canal]++] = msg->clock;
}

static void ImprimeSnapshotTravado(void) {
    flockfile(stdout);
    printf("[Snapshot P%d] Estado salvo = (%d,%d,%d)\n", meu_rank,
           snapshot.estado.p[0], snapshot.estado.p[1], snapshot.estado.p[2]);
    for (int origem = 0; origem < NUM_PROCESSOS; origem++) {
        if (origem == meu_rank)
            continue;
        printf("[Snapshot P%d] Estado do canal %d->%d = {", meu_rank, origem, meu_rank);
        for (int k = 0; k < snapshot.qtd_canal[origem]; k++) {
            const Clock *c = &snapshot.canal[origem][k];
            printf("%s(%d,%d,%d)", k > 0 ? ", " : "", c->p[0], c->p[1], c->p[2]);
        }
        printf("}\n");
    }
    fflush(stdout);
    funlockfile(stdout);
}

static void VerificaConclusaoTravado(void) {
    if (snapshot.estado_salvo && snapshot.canais_pendentes == 0 && !snapshot.concluido) {
        snapshot.concluido = 1;
        ImprimeSnapshotTravado();
    }
}

static void TrataMarcadorRecebidoTravado(const Mensagem *msg) {
    int canal = msg->processo;

    if (!snapshot.iniciado) {
        snapshot.iniciado = 1;
        snapshot.marcador_recebido[canal] = 1;
        snapshot.canais_pendentes = NUM_PROCESSOS - 2;
        EnfileiraTravado(&fila_recepcao, msg);
        return;
    }

    if (!snapshot.marcador_recebido[canal]) {
        snapshot.marcador_recebido[canal] = 1;
        snapshot.canais_pendentes--;
    }
    VerificaConclusaoTravado();
}

static void EntregaMensagemRecebida(const Mensagem *msg) {
    pthread_mutex_lock(&fila_recepcao.mutex);
    if (EhMarcador(&msg->clock)) {
        TrataMarcadorRecebidoTravado(msg);
    } else {
        EnfileiraTravado(&fila_recepcao, msg);
        GravaRelogioTravado(msg);
    }
    pthread_mutex_unlock(&fila_recepcao.mutex);
}

static void EnviaMarcadores(void) {
    Mensagem marcador;

    marcador.clock = NovoMarcador();
    for (int dest = 0; dest < NUM_PROCESSOS; dest++) {
        if (dest == meu_rank)
            continue;
        marcador.processo = dest;
        Enfileira(&fila_envio, &marcador);
    }
}

static void SalvaEstadoParticipante(const Clock *clock) {
    pthread_mutex_lock(&fila_recepcao.mutex);
    if (snapshot.estado_salvo) {
        pthread_mutex_unlock(&fila_recepcao.mutex);
        return;
    }
    snapshot.estado = *clock;
    snapshot.estado_salvo = 1;
    VerificaConclusaoTravado();
    pthread_mutex_unlock(&fila_recepcao.mutex);

    EnviaMarcadores();
}

void PrintClock(const char *acao, Clock *clock) {
    printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n",
           meu_rank, acao, clock->p[0], clock->p[1], clock->p[2]);
    fflush(stdout);
}

void Event(Clock *clock) {
    clock->p[meu_rank]++;
    PrintClock("Evento interno", clock);
}

void Send(int dest, Clock *clock) {
    Mensagem msg;

    clock->p[meu_rank]++;
    msg.processo = dest;
    msg.clock = *clock;
    Enfileira(&fila_envio, &msg);

    PrintClock("Envio de mensagem", clock);
}

void Receive(Clock *clock) {
    Mensagem msg;

    for (;;) {
        if (!Desenfileira(&fila_recepcao, &msg)) {
            fprintf(stderr, "[P%d] RECEIVE chamado sem mensagens a receber\n", meu_rank);
            Falha("Receive", 0);
        }
        if (!EhMarcador(&msg.clock))
            break;
        SalvaEstadoParticipante(clock);
    }

    clock->p[meu_rank]++;
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (msg.clock.p[i] > clock->p[i])
            clock->p[i] = msg.clock.p[i];
    }

    PrintClock("Recebimento de mensagem", clock);
}

void Snapshot(Clock *clock) {
    pthread_mutex_lock(&fila_recepcao.mutex);
    if (snapshot.iniciado) {
        pthread_mutex_unlock(&fila_recepcao.mutex);
        fprintf(stderr, "[P%d] SNAPSHOT ignorado: ja existe um snapshot em andamento\n",
                meu_rank);
        return;
    }
    snapshot.iniciado = 1;
    snapshot.estado = *clock;
    snapshot.estado_salvo = 1;
    snapshot.canais_pendentes = NUM_PROCESSOS - 1;

    for (int i = 0; i < fila_recepcao.quantidade; i++) {
        int pos = (fila_recepcao.inicio + i) % TAMANHO_FILA;
        GravaRelogioTravado(&fila_recepcao.itens[pos]);
    }
    pthread_mutex_unlock(&fila_recepcao.mutex);

    EnviaMarcadores();
}

static void FinalizaSnapshot(Clock *clock) {
    Mensagem msg;

    while (Desenfileira(&fila_recepcao, &msg)) {
        if (EhMarcador(&msg.clock))
            SalvaEstadoParticipante(clock);
    }

    pthread_mutex_lock(&fila_recepcao.mutex);
    if (!snapshot.concluido)
        fprintf(stderr, "[P%d] Snapshot nao foi concluido\n", meu_rank);
    pthread_mutex_unlock(&fila_recepcao.mutex);
}

void process0(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(1, &clock);
    Snapshot(&clock);
    Receive(&clock);
    Send(2, &clock);
    Receive(&clock);
    Send(1, &clock);
    Event(&clock);
    Event(&clock);
    Receive(&clock);
    Send(2, &clock);
    Receive(&clock);
    Send(1, &clock);

    FinalizaSnapshot(&clock);
}

void process1(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Send(0, &clock);
    Receive(&clock);
    Receive(&clock);
    Receive(&clock);
    Send(0, &clock);
    Event(&clock);
    Receive(&clock);
    Send(2, &clock);

    FinalizaSnapshot(&clock);
}

void process2(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(0, &clock);
    Receive(&clock);
    Send(1, &clock);
    Event(&clock);
    Send(0, &clock);
    Receive(&clock);
    Receive(&clock);

    FinalizaSnapshot(&clock);
}

static void *ThreadReceptora(void *arg) {
    int esperadas = *(const int *) arg;
    Mensagem msg;
    MPI_Status status;

    for (int i = 0; i < esperadas; i++) {
        VerificaMPI(MPI_Recv(msg.clock.p, NUM_PROCESSOS, MPI_INT, MPI_ANY_SOURCE,
                             TAG_CLOCK, MPI_COMM_WORLD, &status), "MPI_Recv");
        msg.processo = status.MPI_SOURCE;
        EntregaMensagemRecebida(&msg);
    }

    FechaFila(&fila_recepcao);
    return NULL;
}

static void *ThreadCentral(void *arg) {
    (void) arg;

    if (meu_rank == 0)
        process0();
    else if (meu_rank == 1)
        process1();
    else
        process2();

    FechaFila(&fila_envio);
    return NULL;
}

static void *ThreadEmissora(void *arg) {
    Mensagem msg;
    (void) arg;

    while (Desenfileira(&fila_envio, &msg)) {
        VerificaMPI(MPI_Send(msg.clock.p, NUM_PROCESSOS, MPI_INT, msg.processo,
                             TAG_CLOCK, MPI_COMM_WORLD), "MPI_Send");
    }
    return NULL;
}

int main(void) {
    int num_procs, nivel_thread, mensagens_esperadas;
    pthread_t receptora, central, emissora;

    MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, &nivel_thread);
    MPI_Comm_rank(MPI_COMM_WORLD, &meu_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

    if (nivel_thread < MPI_THREAD_MULTIPLE) {
        if (meu_rank == 0)
            fprintf(stderr, "Esta implementação de MPI não suporta "
                            "MPI_THREAD_MULTIPLE\n");
        MPI_Finalize();
        return EXIT_FAILURE;
    }

    if (num_procs != NUM_PROCESSOS) {
        if (meu_rank == 0)
            fprintf(stderr, "Este programa requer exatamente %d processos "
                            "(use: mpiexec -n %d ./rvet_etapa4)\n",
                    NUM_PROCESSOS, NUM_PROCESSOS);
        MPI_Finalize();
        return EXIT_FAILURE;
    }

    mensagens_esperadas = RECEBIMENTOS_ESPERADOS[meu_rank] + (NUM_PROCESSOS - 1);

    IniciaFila(&fila_recepcao);
    IniciaFila(&fila_envio);

    VerificaPthread(pthread_create(&receptora, NULL, ThreadReceptora,
                                   &mensagens_esperadas),
                    "pthread_create (receptora)");
    VerificaPthread(pthread_create(&central, NULL, ThreadCentral, NULL),
                    "pthread_create (central)");
    VerificaPthread(pthread_create(&emissora, NULL, ThreadEmissora, NULL),
                    "pthread_create (emissora)");

    pthread_join(receptora, NULL);
    pthread_join(central, NULL);
    pthread_join(emissora, NULL);

    DestroiFila(&fila_recepcao);
    DestroiFila(&fila_envio);

    MPI_Finalize();
    return EXIT_SUCCESS;
}
