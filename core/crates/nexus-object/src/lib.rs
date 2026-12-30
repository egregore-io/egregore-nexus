use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, FnArg, ImplItem, ItemImpl, Pat};

use heck::ToLowerCamelCase;

#[proc_macro_attribute]
pub fn object(_: TokenStream, input: TokenStream) -> TokenStream {
    let block = parse_macro_input!(input as ItemImpl);
    let ty = &block.self_ty;
    let object = quote!(#ty).to_string();
    let prefix = object.to_lowercase();
    let id = format!("{prefix}Id");
    let expected = format!("expected{object}Id");
    let mut entries = Vec::new();
    let mut arms = Vec::new();
    for item in &block.items {
        let ImplItem::Fn(f) = item else { continue };
        let ident = &f.sig.ident;
        let method = ident.to_string().to_lower_camel_case();
        let wire = format!("{prefix}.{method}");
        let capability = format!("{wire}.guarded.v1");
        let output = &f.sig.output;
        if quote!(#output).to_string().replace(' ', "") != "->Result<(),RpcError>" {
            return syn::Error::new_spanned(output, format!("{wire}: unsupported result type"))
                .to_compile_error().into();
        }
        let mut args = Vec::new();
        for arg in &f.sig.inputs {
            let FnArg::Typed(arg) = arg else { continue };
            let ty = &arg.ty;
            let Pat::Ident(name) = &*arg.pat else { panic!("{wire}: expected named argument") };
            if quote!(#ty).to_string() != "String" {
                return syn::Error::new_spanned(ty, format!("{wire}: unsupported argument type"))
                    .to_compile_error().into();
            }
            args.push(name.ident.to_string().to_lower_camel_case());
        }
        entries.push(quote! {
            serde_json::json!({"object":#object,"id":#id,"method":#method,"wire":#wire,
                "capability":#capability,"result":"void","fields":{#expected:"self.id",
                    "name":"self.name", #(#args:concat!("arg.",#args)),*}})
        });
        arms.push(quote! { #wire => self.#ident(#(field(#args)?),*).await, });
    }
    quote! {
        #block
        impl #ty {
            pub fn commands() -> &'static [serde_json::Value] {
                static METHODS: std::sync::OnceLock<Vec<serde_json::Value>> = std::sync::OnceLock::new();
                METHODS.get_or_init(|| vec![#(#entries),*])
            }
            async fn dispatch(&self, method: &str, params: &Value) -> Result<(), RpcError> {
                let field = |key: &str| params[key].as_str().map(str::to_owned)
                    .ok_or_else(|| invalid_params("missing command argument"));
                match method { #(#arms)* _ => Err(invalid_params("unknown object method")) }
            }
        }
    }.into()
}
