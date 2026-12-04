export function InputValidation (input: number) {
    if(input<0){
        throw new RangeError("input must be a non-negative number");
    }

    if(Number.isNaN(input)){
        throw new RangeError("input must be a number");
    }

    if(!Number.isFinite(input)){
        throw new RangeError("input must be finite");
    }
}