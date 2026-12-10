#include "operators/IndexNestedLoopsJoin.h"

#include <cassert>
#include <utility>

namespace ops {

IndexNestedLoopsJoin::IndexNestedLoopsJoin(Operator& outer, heapfile::HeapFile& inner_file,
                                           Probe probe, Predicate predicate,
                                           InnerPredicate inner_predicate)
    : outer_(&outer), inner_file_(&inner_file), probe_(std::move(probe)),
      predicate_(std::move(predicate)), inner_predicate_(std::move(inner_predicate)) {}

// IndexNestedLoopsJoin::open — start one run: open the outer child and
// pull its first tuple; if there is one, probe the index with it and
// position at the probe result's start. This is the "for each r in R"
// initialization: one outer tuple in hand, one probe's row ids waiting.
//
// TODO(student): implement open (the lecture's index nested loops join,
// slide 15; the class comment in operators/IndexNestedLoopsJoin.h holds
// the full contract). Open the outer child, pull its first tuple into
// outer_row_, and — when a tuple came back — fill matches_ by probing
// with it (probe_(*outer_row_)) and reset position_ to 0. Set running_.
// Honor the header's contract: assert (or refuse) an already-open join
// and a closed inner file.
void IndexNestedLoopsJoin::open() {
    assert(!running_ && "IndesxNestedLoopsJoin::open on an already open join");
    assert(inner_file_->is_open() && "IndexNestedLoopsJoin::open on a closed inner file");
    outer_->open();
    outer_row_ = outer_->next();
    matches_.clear();
    position_ = 0;
    if (outer_row_) {
        matches_ = probe_(*outer_row_);
    }
    running_ = true;
}

// IndexNestedLoopsJoin::next — the next matching pair as one combined
// tuple: walk the current probe's row ids under the current outer tuple
// (fetch each from the inner file, apply the inner predicate to the raw
// row BEFORE combining, append the inner columns after the outer's,
// then let the join predicate decide over the combination); when the
// probe result runs dry, advance the outer tuple and probe again — one
// probe per outer tuple, the lecture's cost.
//
// TODO(student): implement next (slide 15's
//     for each r in R do
//         Iterator T = I.search(r[i])
//         for each s in T do
//             add t = <r,s>
// ; the class comment in operators/IndexNestedLoopsJoin.h holds the
// full contract, and operators/NestedLoopsJoin.cpp — provided — shows
// the sibling cursor shape). While outer_row_ is present: fetch
// matches_[position_] from inner_file_ (one find() pin, released by the
// call), skip the row when inner_predicate_ is set and rejects it,
// otherwise combine (outer columns first, inner appended) and return it
// when predicate_ is null or accepts. When matches_ run dry, pull the
// next outer tuple and probe again. Return nullopt once the outer side
// is exhausted — and keep answering nullopt afterwards.
std::optional<tuple::Tuple> IndexNestedLoopsJoin::next() {
    // Reference: Based on the slides if we have Car and Drive tables
    // FROM car c JOIN Driver d ON c.car_owner = d.did
    // matches_ holds row ids of every driver whose did equals the current car row's car_owner values
    // so outer or car could look like cid = 1 & car_owner = 42, cid = 2 & car_owner = 99, etc.
    // so inner or driver indexed on did has rows with did 42 none on did 99
    // so when we use matches_ we have for example the rid of driver 42, and then our inner loop fetches it and combines it
    // as car1 + driver42 in columns what we would expect out of the sql query

    //position_ is at the end of matches_ so take car 2 and probe 99, now there are no matches, so our matches_
    // becomes empty.

    /*
     * Outer_: Outer input R
     * inner_file_: Inner Table S
     *
     *
     * Situation:
     *
     * (Outside While) We need to be able to go through the outer table
     * (Inner While) We want to explore all the matches on inner index found for that outer element.
     *
     * Using the example of cars and drivers. A driver for example could have many cars;
     * multiple cars can map to a singular driver id: did for this reason depending on how we read
     * our query we have two cases. FROM car c JOIN Driver d ON c.car_owner = d.did
     * or FROM car c JOIN Driver d ON  d.did = c.car_owner
     *
     * Its simple but when we move to match using the ON condition this means we have two cases:
     * Outer -> Car
     * Inner -> Driver
     * 1 car could have just 1 Driver
     *
     * Outer -> Driver
     * Inner -> Car
     * 1 Driver could have many cars we need to loop through all them.
     *
     */
    assert(running_ && "IndexNestedLoopsJoin::next before open");
    while (outer_row_) { // for each "car" outer row

        while (position_ < matches_.size()) { // for each driver(inner row) the index found for that car (outer row)

            tuple::Tuple inner = inner_file_->find(matches_[position_++]);
            if (inner_predicate_ && !inner_predicate_(inner)) {
                continue;
            }

            // Go over Inner's columns and append them to the outer row.
            tuple::Tuple combined = *outer_row_;
            for (std::size_t i = 0; i < inner.column_count(); ++i) {
                combined.add_column(inner.column(i));
            }
            if (!predicate_ || predicate_(combined)) {
                return combined;
            }
        }
        // Finished the loop get the next one
        // one index probe per outer probe
        outer_row_ = outer_->next();
        if (outer_row_) {
            matches_ = probe_(*outer_row_);
            position_ = 0;
        }
    }
    return std::nullopt;
}

// IndexNestedLoopsJoin::close — end the run: close the outer child and
// drop the probe state (the matches vector, the cursor, the running
// flag). Idempotent: a closed join closes as a no-op.
//
// TODO(student): implement close per the header's contract.
void IndexNestedLoopsJoin::close() {
    if (running_) {
        outer_->close();
        outer_row_.reset();
        matches_.clear();
        position_ = 0;
        running_ = false;
        }
    }
}
