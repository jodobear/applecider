import Std

namespace Profile

-- Handwritten executable rank model, not extracted Rust.
structure Rank where
  time : Nat
  id : Nat
  deriving DecidableEq, Repr

def wins (a b : Rank) : Bool :=
  if a.time > b.time then true
  else if a.time == b.time then a.id < b.id else false

def offer (current : Option Rank) (candidate : Rank) : Option Rank :=
  match current with
  | none => some candidate
  | some old => if wins candidate old then some candidate else some old

def select : List Rank → Option Rank
  | [] => none
  | a :: rest => offer (select rest) a

def reversedWins (a b : Rank) : Bool :=
  decide (b.time < a.time ∨ (a.time = b.time ∧ b.id < a.id))

end Profile
