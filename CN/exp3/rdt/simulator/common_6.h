/* Data structures. */

typedef enum {frame_arrival, cksum_err, timeout, network_layer_ready, ack_timeout} event_type;
#include "protocol.h"
typedef unsigned long bigint;	/* bigint integer type available */

/* General constants */
#define TICK_SIZE (sizeof(tick))
#define DELTA 10		/* must be greater than NR_TIMERS so each
				 * timer can go off at a separate tick.
				 */

/* Reply codes sent by workers back to main. */
#define OK      1		/* normal response */
#define NOTHING 2		/* worker did nothing */

/* Simulation parameters. */
extern int protocol;			/* protocol we are simulating */
extern bigint timeout_interval;	/* timeout interval in ticks */
extern int pkt_loss;			/* controls packet loss rate: 0 to 990 */
extern int garbled;			/* control cksum error rate: 0 to 990 */
extern int debug_flags;		/* debug flags */ 
extern int delivery_variance;	/* delivery time variance in ticks (Question 6) */

/* File descriptors for pipes. */
extern int r1, w1, r2, w2, r3, w3, r4, w4, r5, w5, r6, w6;

/* Filled in by main to tell each worker its id. */
extern int id;				/* 0 or 1 */

extern bigint zero;

extern int mrfd, mwfd, prfd;
