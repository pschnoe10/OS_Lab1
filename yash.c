#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sys/stat.h>


#define MAX_TOKENS 256
#define MAX_JOBS 20
#define CMDLINE_MAX 2048
#define PERMS (S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH)

typedef struct Command {
    char *argv[MAX_TOKENS]; // argv list for execvp
    int argc;
    char *infile;
    char *outfile;
    char *errfile;
    int background;
} Command;

typedef struct ParsedLine{
    Command cmd1;
    Command cmd2;
    int has_pipe; // 1 if cmd1 | cmd2
} ParsedLine;

typedef enum {
    JOB_RUNNING,
    JOB_STOPPED,
    JOB_DONE
} job_state_t;

typedef struct Job {
    pid_t pgid;
    int used;
    int job_id;
    job_state_t state;
    int notified_done;
    char cmdline[CMDLINE_MAX];
} Job;

static Job job_table[MAX_JOBS];
static int next_job_id =1;
static volatile sig_atomic_t sigchild_pending =0;
static pid_t shell_pgid = -1;

static Job* find_job_by_pgid(pid_t pgid){
    for (int i =0; i<MAX_JOBS; i++){
        if (job_table[i].used && job_table[i].pgid == pgid){
            return &job_table[i];
        }
    }
    return NULL;
}

static Job* most_recent_job(void){
    Job *most_recent = NULL;
    for (int i =0; i<MAX_JOBS; i++){
      if (!job_table[i].used) continue;
      if (!most_recent || job_table[i].job_id > most_recent->job_id){
        most_recent = &job_table[i];
      }
    }
    return most_recent;
}

static Job* most_recent_stopped_job(void){
    Job *most_recent = NULL;
    for (int i =0; i<MAX_JOBS; i++){
        if (!job_table[i].used) continue;
        if (job_table[i].state != JOB_STOPPED) continue;
        if(!most_recent || job_table[i].job_id > most_recent->job_id){
            most_recent = &job_table[i];
        }
    }
    return most_recent;
}

static int alloc_job_slot(void){
    for (int i=0; i<MAX_JOBS; i++){
        if (!job_table[i].used){
            return i;
        }
    }
    return -1;
}

static Job* add_job(pid_t pgid, job_state_t st, const char *cmdline){
    int idx = alloc_job_slot();
    if(idx<0) return NULL;

    job_table[idx].used =1;
    job_table[idx].pgid = pgid;
    job_table[idx].state = st;
    job_table[idx].notified_done =0;
    job_table[idx].job_id = next_job_id++;

    strncpy(job_table[idx].cmdline, cmdline ? cmdline : "", CMDLINE_MAX -1);
    job_table[idx].cmdline[CMDLINE_MAX -1] = '\0';
    return &job_table[idx];
}

static void sigchld_handler(int signo){
    (void)signo;
    sigchild_pending =1;
}

static void init_shell_job_control(void){
    shell_pgid = getpid();

    if (setpgid(shell_pgid, shell_pgid) <0){
        perror("setpgid");
        exit(1);
    }

    if (tcsetpgrp(STDIN_FILENO, shell_pgid)<0){
        perror("tcsetpgrp");
        exit(1);
    }

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    struct sigaction sa;
    sa.sa_handler = sigchld_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    if(sigaction(SIGCHLD, &sa, NULL)<0){
        perror("sigaction");
        exit(1);
    }
}

static void init_command(Command *cmd){
    cmd->argc = 0;
    cmd->infile = NULL;
    cmd->outfile = NULL;
    cmd->errfile = NULL;
    cmd->background = 0;

    for (int i = 0; i < MAX_TOKENS; i++) {
        cmd->argv[i] = NULL;
    }
}
static void init_parsed_line(ParsedLine *p) {
    init_command(&p->cmd1);
    init_command(&p->cmd2);
    p->has_pipe = 0;
}

static int add_arg(Command *cmd, char *tok) {
    if (cmd->argc >= MAX_TOKENS - 1) return -1;
    cmd->argv[cmd->argc++] = tok;
    cmd->argv[cmd->argc] = NULL;
    return 0;
}

// Redirection Helpers
static int redirect_fd_to_file(int target_fd, const char *path, int flags, mode_t mode){
    int fd = open(path, flags, mode);
    if(fd<0) return -1;

    if (dup2(fd,target_fd)<0){
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

// Child Process Redirection
static int apply_redirections(const Command *cmd){
    if(cmd->infile){
        if(redirect_fd_to_file(STDIN_FILENO, cmd->infile, O_RDONLY, 0)<0){
            return -1;
        }
    }
    if(cmd->outfile){
        if(redirect_fd_to_file(STDOUT_FILENO, cmd->outfile, O_WRONLY | O_CREAT | O_TRUNC, PERMS)<0){
            return -1;
        }
    }
    if(cmd->errfile){
        if(redirect_fd_to_file(STDERR_FILENO, cmd->errfile, O_WRONLY | O_CREAT | O_TRUNC, PERMS)<0){
            return -1;
        }
    }
    return 0;
}

static void set_child_default_signal(int signo){
    
    (void)signal(signo, SIG_DFL);
}

static int run_pipeline(const Command *left, const Command *right){
    int fds[2];
    if (pipe(fds)<0){
        perror("pipe");
        return -1;
    }

    pid_t pid1 = fork();
    if (pid1<0){
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        return -1;
    }
    
    // Left child
    if (pid1==0){
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if(dup2(fds[1], STDOUT_FILENO)<0) exit(1);

        close (fds[0]);
        close (fds[1]);

        // Apply redirections for left command
        if (apply_redirections(left)<0) exit(1);
        execvp(left->argv[0], left->argv);
        exit(1);

    }

    pid_t pid2 = fork();
    if (pid2<0){
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        waitpid(pid1, NULL, 0);
        return -1;
    }

    // Right child
    if(pid2==0){
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if (dup2(fds[0], STDIN_FILENO)<0) exit(1);
        close (fds[0]);
        close (fds[1]);

        // Apply redirections for right command
        if (apply_redirections(right)<0) exit(1);
        execvp(right->argv[0], right->argv);
        exit(1);
    }

    // Parent process must close both ends of the pipe
    close (fds[0]);
    close (fds[1]);

    // Wait for both children
    int status1 = 0, status2 =0;
    while (waitpid(pid1, &status1, 0)<0 && errno == EINTR) {}
    while(waitpid(pid2, &status2, 0)<0 && errno == EINTR) {}
    
    // // Check for errors in children
    // if ((WIFEXITED(status1) && WEXITSTATUS(status1) == 127) || WIFEXITED(status2) && WEXITSTATUS(status2) == 127){
    //     (void)write(STDOUT_FILENO, "\n", 1);
    // }
    return 0;
}

static void update_jobs_from_waitpid(void){
    int status;
    pid_t pid;

    while((pid = waitpid(-1,&status, WNOHANG | WUNTRACED | WCONTINUED))>0){
        pid_t pgid = getpgid(pid);
        if(pgid<0) continue;

        Job *j = find_job_by_pgid(pgid);
        if(!j) continue;

        if(WIFSTOPPED(status)){
            j->state = JOB_STOPPED;
        } else if(WIFCONTINUED(status)){
            j->state = JOB_RUNNING;
        } else if(WIFEXITED(status) || WIFSIGNALED(status)){
            j->state = JOB_DONE;
        }
    }
    sigchild_pending=0;
}

static void print_done(void){
    for(int i=0;i<MAX_JOBS; i++){
        if(!job_table[i].used) continue;
        if(job_table[i].state == JOB_DONE && !job_table[i].notified_done){
            printf("[%d]- Done %s\n",job_table[i].job_id, job_table[i].cmdline);
            job_table[i].notified_done=1;
            job_table[i].used =0;
        }
    }
}

static int wait_for_foreground_job(pid_t pgid){
    int status;
    pid_t w;

    while(1){
        w=waitpid(-pgid, &status, WUNTRACED);

        if(w<0){
            if(errno == EINTR) continue;
            break;
        }

        if(WIFSTOPPED(status)){
            Job *j = find_job_by_pgid(pgid);
            if(j) j->state = JOB_STOPPED;
            return 0;
        }

        if(WIFEXITED(status) || WIFSIGNALED(status)){
            continue;
        }
    }
    return 0;
}

static const char* state_str(job_state_t st){
    switch(st){
        case JOB_RUNNING: return "Running";
        case JOB_STOPPED: return "Stopped";
        case JOB_DONE: return "Done";
    }
    return "";
}

static void builtin_jobs(void){
    Job *recent = most_recent_job();

    for(int i=0; i<MAX_JOBS; i++){
        if(!job_table[i].used) continue;
        if(job_table[i].state == JOB_DONE) continue;
        char pm = (recent && job_table[i].job_id == recent->job_id) ? '+' : '-';

        printf("[%d] %c %s %s%s\n", job_table[i].job_id,pm,state_str(job_table[i].state),job_table[i].cmdline, (job_table[i].state == JOB_RUNNING ? " &": ""));
    }
}

static void builtin_fg(void){
    Job *j = most_recent_job();
    if(!j) return;

    printf("%s\n",j->cmdline);
    kill(-j->pgid, SIGCONT);
    j->state = JOB_RUNNING;
    tcsetpgrp(STDIN_FILENO, j->pgid);
    wait_for_foreground_job(j->pgid);
    tcsetpgrp(STDIN_FILENO, shell_pgid);
    update_jobs_from_waitpid();

    if(j->state == JOB_DONE){
        j->used=0;
    }
}

static void builtin_bg(void){
    Job *j = most_recent_stopped_job();
    if(!j) return;

    kill(-j->pgid, SIGCONT);
    j->state = JOB_RUNNING;
    Job *recent = most_recent_job();
    char pm = (recent && j->job_id == recent->job_id) ? '+' : '-';
    printf("[%d] %c Running %s &\n", j->job_id, pm, j->cmdline);
}

int run_command(const Command *cmd, const char *cmdline){
    if(!cmd || !cmd->argv[0]){
        (void)write(STDOUT_FILENO, "\n", 1);
        return 0;
    }

    sigset_t block, prev;
    sigemptyset(&block);
    sigaddset(&block,SIGCHLD);
    sigprocmask(SIG_BLOCK, &block, &prev);

    pid_t pid = fork();
    if(pid<0){
        sigprocmask(SIG_SETMASK, &prev, NULL);
        perror("fork");
        return -1;
    }
    if(pid==0){
        sigprocmask(SIG_SETMASK, &prev, NULL);
        setpgid(0,0);
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if(apply_redirections(cmd)<0) exit(1);

        execvp(cmd->argv[0],cmd->argv);
        exit(1);

        // // Child process
        // set_child_default_signal(SIGINT);
        // set_child_default_signal(SIGTSTP);

        // if(apply_redirections(cmd)<0){
        //     perror("redirection");
        //     exit(1);
        // }

        // execvp(cmd->argv[0], cmd->argv);
        // perror("execvp");
        // exit(1);
    }

    // Parent puts child in its own group
    setpgid(pid,pid);

    //Update job table
    Job *j = add_job(pid,JOB_RUNNING, cmdline);

    // Too many jobs (>20)
    if(!j){
        kill(-pid,SIGKILL);
        sigprocmask(SIG_SETMASK, &prev, NULL);
        return -1;
    }

    sigprocmask(SIG_SETMASK, &prev, NULL);

    if(cmd->background){
        return 0;
    }

    // Give terminal to child group
    tcsetpgrp(STDIN_FILENO, pid);
    wait_for_foreground_job(pid);
    tcsetpgrp(STDIN_FILENO, shell_pgid);
    update_jobs_from_waitpid();

    Job *jf = find_job_by_pgid(pid);
    if(jf && jf->state == JOB_DONE){
        jf->used = 0;
    }
    return 0;


        // Parent process
    //     if(cmd->background){
    //         return 0;
    //         // LATER: ADD TO JOB TABLE
    //     }
    //     int status =0;
    //     while(waitpid(pid, &status, 0)<0){
    //         if(errno == EINTR) continue;
    //         break;
    //     }

    //     if(WIFEXITED(status) && WEXITSTATUS(status) == 127){
    //         (void)write(STDOUT_FILENO, "\n", 1);
    //     }
    //  return 0;
}

int parse_line(char *line, ParsedLine *out){
    init_parsed_line(out);

    if (line == NULL) return -1;

    // Tokenize by whitespace
    char *saveptr = NULL;
    char *tok = strtok_r(line, " \t\r\n", &saveptr);
    if (tok==NULL) return -1; // empty input

    Command *cur = &out->cmd1;

    while(tok !=NULL){

        // Pipe
        if (strcmp(tok, "|")==0){
            out->has_pipe=1;
            cur = &out->cmd2;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Background
        if (strcmp(tok, "&")==0){
            out->cmd1.background =1;
            tok = strtok_r(NULL, " \t\r\n",&saveptr);
            continue;
        }

        // Input redirection
        if (strcmp(tok, "<") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->infile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Output redirection
        if (strcmp(tok, ">") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->outfile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Stderr redirection
        if (strcmp(tok, "2>") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->errfile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }
        add_arg(cur, tok);
        tok = strtok_r(NULL, " \t\r\n", &saveptr);
    }

    // If cmd1 has no program name, it's invalid
    if (out->cmd1.argv[0] == NULL) return -1;

    // If we have a pipe, cmd2 must have a program name
    if (out->has_pipe && out->cmd2.argv[0] == NULL) return -1;

    // Project rule: & and | are mutually exclusive
    if (out->has_pipe && out->cmd1.background) return -1;

    return 0;
}

int main(int argc, char *argv[]){

    (void)argc; (void)argv;
    init_shell_job_control();

    char line[2048];
    
    while(1){
        if(sigchild_pending) update_jobs_from_waitpid();
        printf("# ");
        fflush(stdout);

        // ctrl+D
        if(!fgets(line,sizeof(line), stdin)){
            break;
        }

        if(sigchild_pending) update_jobs_from_waitpid();
        print_done();

        char line_copy[CMDLINE_MAX];
        strncpy(line_copy, line, CMDLINE_MAX-1);
        line_copy[CMDLINE_MAX-1]='\0';
        size_t n = strlen(line_copy);
        if(n>0 && line_copy[n-1]=='\n') line_copy[n-1]='\0';

        ParsedLine p;
        if (parse_line(line, &p)!=0){
            printf("\n");
            continue;
        }

        if(!p.has_pipe && p.cmd1.argv[0]){
            if(strcmp(p.cmd1.argv[0], "jobs")==0){
                builtin_jobs();
                continue;
            }
            if(strcmp(p.cmd1.argv[0], "fg")==0){
                builtin_fg();
                continue;
            }
            if(strcmp(p.cmd1.argv[0], "bg")==0){
                builtin_bg();
                continue;
            }
        }

        if(p.has_pipe){
            // TO DO
            printf("Pipeline job control not wired yet.\n");
        } else{
            run_command(&p.cmd1, line_copy);
        }
    }
    return 0;

    //     ParsedLine p;
    //     if(parse_line(line, &p)==0){
    //         if(p.has_pipe){
    //             run_pipeline(&p.cmd1, &p.cmd2);
    //         } else{
    //             run_command(&p.cmd1);
    //         }
    //     } else{
    //        printf("\n");
    //     }
    // }
    // return 0;

}