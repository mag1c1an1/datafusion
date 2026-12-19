// SPDX-License-Identifier: Apache-2.0
//! A syntactic lead generator. No type resolution or macro expansion.
use std::io::{self, BufRead};
use syn::visit::{self, Visit};
use syn::{
    Attribute, Expr, ExprCall, ExprMethodCall, Ident, ImplItemFn, ItemFn, ItemMod, Macro,
    TraitItemFn,
};

fn test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|a| {
        let last = a.path().segments.last().unwrap().ident.to_string();
        matches!(last.as_str(), "test" | "rstest" | "bench" | "test_case")
            || (last == "cfg" && a.parse_args::<Ident>().is_ok_and(|i| i == "test"))
    })
}

struct Survey<'a> {
    path: &'a str,
    function: String,
}

impl Survey<'_> {
    fn hit(&self, i: &Ident, class: &str, name: &str) {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            self.path,
            i.span().start().line,
            self.function,
            class,
            name
        );
    }
    fn classify(&self, owner: &str, i: &Ident) {
        let call = i.to_string();
        let symbol = if owner.is_empty() {
            call.clone()
        } else {
            format!("{owner}::{call}")
        };
        let kind = match (owner, call.as_str()) {
            ("ManagedVec" | "LedgerAllocator" | "NodeMemoryManager", _)
            | (
                _,
                "try_use_allocator" | "try_reserve_groups" | "new_lease"
                | "try_reserve_floor" | "try_charge",
            ) => "managed",
            ("MemoryConsumer", "new") | (_, "memory_pool" | "claim" | "query_memory") => {
                "pool"
            }
            (_, "try_grow" | "try_resize") => "try_grow_resize",
            (_, "grow" | "resize") => "grow_resize",
            (
                _,
                "get_array_memory_size"
                | "get_slice_memory_size"
                | "get_buffer_memory_size"
                | "count_batch"
                | "count_array"
                | "get_record_batch_memory_size"
                | "allocated_size"
                | "estimate_memory_size",
            ) => "measure",
            (
                _,
                "allocate"
                | "allocate_zeroed"
                | "alloc"
                | "alloc_zeroed"
                | "realloc"
                | "try_reallocate"
                | "from_custom_allocation",
            ) => "raw",
            ("Arc" | "Rc" | "Box", "new" | "pin" | "try_new") => "owner",
            (
                _,
                "take"
                | "interleave"
                | "concat"
                | "concat_batches"
                | "lexsort_to_indices"
                | "cast"
                | "filter_record_batch"
                | "sort_to_indices"
                | "zip",
            ) if !owner.is_empty() => "kernel_name",
            (
                _,
                "with_capacity"
                | "try_with_capacity"
                | "from_len_zeroed"
                | "try_from_len_zeroed"
                | "new_zeroed"
                | "with_capacity_and_hasher",
            ) => "capacity",
            (
                "Vec" | "String" | "BytesMut" | "HashMap" | "HashSet" | "HashTable"
                | "MutableBuffer" | "Buffer" | "VecDeque",
                "new" | "from" | "from_slice" | "copy_from_slice",
            ) => "container",
            (ty, "new" | "try_new") if ty.ends_with("Builder") => "builder",
            (
                _,
                "reserve"
                | "reserve_exact"
                | "try_reserve"
                | "try_reserve_exact"
                | "extend_from_slice"
                | "push_accounted"
                | "insert_accounted"
                | "try_extend_from_slice",
            ) => "growth",
            (
                _,
                "collect" | "try_collect" | "to_vec" | "to_owned" | "to_string"
                | "to_array_of_size" | "into_array" | "to_data",
            ) => "convert",
            (
                _,
                "spill"
                | "spill_batch"
                | "spill_record_batch"
                | "spill_to_disk"
                | "spill_stream"
                | "spill_batches"
                | "spill_file"
                | "spill_buffered_batches",
            ) => "spill",
            _ => return,
        };
        self.hit(i, kind, &symbol);
    }
}

impl<'ast> Visit<'ast> for Survey<'_> {
    fn visit_item_mod(&mut self, m: &'ast ItemMod) {
        if !test_only(&m.attrs)
            && !matches!(
                m.ident.to_string().as_str(),
                "tests" | "test" | "test_utils" | "test_util"
            )
        {
            visit::visit_item_mod(self, m);
        }
    }
    fn visit_item_fn(&mut self, item: &'ast ItemFn) {
        if !test_only(&item.attrs) {
            let prev = std::mem::replace(&mut self.function, item.sig.ident.to_string());
            visit::visit_item_fn(self, item);
            self.function = prev;
        }
    }
    fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
        if !test_only(&item.attrs) {
            let prev = std::mem::replace(&mut self.function, item.sig.ident.to_string());
            visit::visit_impl_item_fn(self, item);
            self.function = prev;
        }
    }
    fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
        if !test_only(&item.attrs) {
            let prev = std::mem::replace(&mut self.function, item.sig.ident.to_string());
            visit::visit_trait_item_fn(self, item);
            self.function = prev;
        }
    }
    fn visit_expr_call(&mut self, e: &'ast ExprCall) {
        if let Expr::Path(p) = e.func.as_ref() {
            let mut parts = p.path.segments.iter().rev();
            if let Some(last) = parts.next() {
                let owner = parts
                    .next()
                    .map(|s| s.ident.to_string())
                    .unwrap_or_else(|| "free".to_owned());
                self.classify(&owner, &last.ident);
            }
        }
        visit::visit_expr_call(self, e);
    }
    fn visit_expr_method_call(&mut self, e: &'ast ExprMethodCall) {
        self.classify("", &e.method);
        visit::visit_expr_method_call(self, e);
    }
    fn visit_macro(&mut self, m: &'ast Macro) {
        let i = &m.path.segments.last().unwrap().ident;
        if i == "vec" || i == "format" {
            self.hit(i, "macro", &format!("{i}!"));
        }
    }
}
fn main() {
    println!("file\tline\tfunction\tkind\tsymbol");
    for pair in io::stdin().lock().lines().map_while(Result::ok) {
        let (name, p) = pair.split_once('\t').unwrap();
        let source = std::fs::read_to_string(p).unwrap();
        let tree = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("{name} at {:?}: {e}", e.span().start()));
        Survey {
            path: name,
            function: "-".to_owned(),
        }
        .visit_file(&tree);
    }
}
